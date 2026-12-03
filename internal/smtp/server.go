package smtp

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"mailforge/internal/emailaddr"
	"mailforge/internal/message"
)

const (
	maxLineSize           = 1000
	maxMessageSize        = 10 * 1024 * 1024
	maxAuthFailures       = 5
	commandIdleTimeout    = 5 * time.Minute
	dataIdleTimeout       = 5 * time.Minute
	responseWriteTimeout  = 10 * time.Second
	tlsHandshakeTimeout   = 10 * time.Second
	authenticationTimeout = 5 * time.Second
)

var (
	errAuthCancelled                      = errors.New("SMTP authentication cancelled")
	errAuthProtocol                       = errors.New("invalid SMTP authentication exchange")
	errUnsupportedAuthMechanism           = errors.New("unsupported SMTP AUTH mechanism")
	errUnauthenticatedListenerMustBeLocal = errors.New("unauthenticated SMTP listener must bind to a loopback IP")
)

type Server struct {
	Address         string
	messageAcceptor MessageAcceptor
	metrics         MetricsRecorder

	submission      bool
	tlsConfig       *tls.Config
	authenticator   Authenticator
	limits          ServerLimits
	connectionSlots chan struct{}
	authSlots       chan struct{}
	dataSlots       chan struct{}
	authRateLimiter AuthAttemptLimiter
	timeouts        connectionTimeouts
}

// connectionTimeouts keeps each blocking SMTP phase bounded independently.
// The fields are private so production callers use the defaults; tests can
// shorten them to exercise timeout behavior without long sleeps.
type connectionTimeouts struct {
	commandIdle    time.Duration
	dataIdle       time.Duration
	tlsHandshake   time.Duration
	authentication time.Duration
}

func (t connectionTimeouts) withDefaults() connectionTimeouts {
	if t.commandIdle <= 0 {
		t.commandIdle = commandIdleTimeout
	}
	if t.dataIdle <= 0 {
		t.dataIdle = dataIdleTimeout
	}
	if t.tlsHandshake <= 0 {
		t.tlsHandshake = tlsHandshakeTimeout
	}
	if t.authentication <= 0 {
		t.authentication = authenticationTimeout
	}
	return t
}

// NewServer creates an unauthenticated SMTP listener for trusted local message
// injection only. StartContext refuses to bind this listener to a non-loopback
// address. Public message submission must use NewSubmissionServer so TLS,
// SMTP AUTH, and sender-domain authorization are enforced.
func NewServer(
	address string,
	messageAcceptor MessageAcceptor,
	metrics MetricsRecorder,
) *Server {
	return newServer(address, messageAcceptor, metrics, false, nil, nil, DefaultServerLimits())
}

// NewSubmissionServer creates an SMTP submission listener. STARTTLS and AUTH are
// mandatory before accepting a message. It uses a process-local limiter and is
// intended for tests and single-process development; multi-replica production
// deployments should use NewSubmissionServerWithRateLimiter. The TLS configuration
// must contain a certificate (or a certificate callback).
func NewSubmissionServer(
	address string,
	messageAcceptor MessageAcceptor,
	metrics MetricsRecorder,
	tlsConfig *tls.Config,
	authenticator Authenticator,
) (*Server, error) {
	return NewSubmissionServerWithLimits(address, messageAcceptor, metrics, tlsConfig, authenticator, DefaultServerLimits())
}

// NewSubmissionServerWithLimits creates an authenticated submission server
// with explicit resource and abuse-prevention limits. It uses a bounded
// process-local AUTH limiter for tests and single-process development.
// Multi-instance production servers should use NewSubmissionServerWithRateLimiter.
func NewSubmissionServerWithLimits(
	address string,
	messageAcceptor MessageAcceptor,
	metrics MetricsRecorder,
	tlsConfig *tls.Config,
	authenticator Authenticator,
	limits ServerLimits,
) (*Server, error) {
	if messageAcceptor == nil {
		return nil, fmt.Errorf("message acceptor is required")
	}
	if tlsConfig == nil || (len(tlsConfig.Certificates) == 0 && tlsConfig.GetCertificate == nil) {
		return nil, fmt.Errorf("a TLS certificate or certificate callback is required")
	}
	if authenticator == nil {
		return nil, fmt.Errorf("SMTP authenticator is required")
	}

	config := tlsConfig.Clone()
	if config.MinVersion < tls.VersionTLS12 {
		config.MinVersion = tls.VersionTLS12
	}

	server := newServer(address, messageAcceptor, metrics, true, config, authenticator, limits)
	server.authRateLimiter = &localAuthAttemptLimiter{limiter: newFixedWindowLimiter(50_000)}
	return server, nil
}

// NewSubmissionServerWithRateLimiter creates an authenticated submission server
// with an injected shared attempt limiter. Production multi-instance deployments
// should pass NewRedisAuthAttemptLimiter; limiter failures are always fail-closed.
func NewSubmissionServerWithRateLimiter(
	address string,
	messageAcceptor MessageAcceptor,
	metrics MetricsRecorder,
	tlsConfig *tls.Config,
	authenticator Authenticator,
	limits ServerLimits,
	rateLimiter AuthAttemptLimiter,
) (*Server, error) {
	if rateLimiter == nil {
		return nil, fmt.Errorf("SMTP authentication rate limiter is required")
	}
	server, err := NewSubmissionServerWithLimits(address, messageAcceptor, metrics, tlsConfig, authenticator, limits)
	if err != nil {
		return nil, err
	}
	server.authRateLimiter = rateLimiter
	return server, nil
}

func newServer(
	address string,
	messageAcceptor MessageAcceptor,
	metrics MetricsRecorder,
	submission bool,
	tlsConfig *tls.Config,
	authenticator Authenticator,
	limits ServerLimits,
) *Server {
	limits = normalizeServerLimits(limits)
	return &Server{
		Address:         address,
		messageAcceptor: messageAcceptor,
		metrics:         metrics,
		submission:      submission,
		tlsConfig:       tlsConfig,
		authenticator:   authenticator,
		limits:          limits,
		connectionSlots: make(chan struct{}, limits.MaxConnections),
		authSlots:       make(chan struct{}, limits.MaxConcurrentAuth),
		dataSlots:       make(chan struct{}, limits.MaxConcurrentData),
		authRateLimiter: &localAuthAttemptLimiter{limiter: newFixedWindowLimiter(50_000)},
	}
}

func (s *Server) Start() error {
	return s.StartContext(context.Background())
}

func (s *Server) StartContext(ctx context.Context) error {
	if !s.submission {
		if err := validateUnauthenticatedListenAddress(s.Address); err != nil {
			return fmt.Errorf("refusing to start unauthenticated SMTP listener: %w", err)
		}
	}

	listener, err := net.Listen("tcp", s.Address)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}

	stopClose := context.AfterFunc(ctx, func() { _ = listener.Close() })
	var connections sync.WaitGroup
	defer func() {
		stopClose()
		_ = listener.Close()
		connections.Wait()
	}()

	log.Println("MailForge SMTP listening on", s.Address)
	for {
		conn, err := listener.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("accept SMTP connection: %w", err)
		}

		select {
		case s.connectionSlots <- struct{}{}:
			connections.Add(1)
			go func(conn net.Conn) {
				defer connections.Done()
				defer func() { <-s.connectionSlots }()
				s.handleConnectionContext(ctx, conn)
			}(conn)
		default:
			_ = writeReplyWithTimeout(conn, "421 4.3.2 Too many concurrent connections", time.Second)
			_ = conn.Close()
		}
	}
}

func (s *Server) handleConnection(conn net.Conn) {
	s.handleConnectionContext(context.Background(), conn)
}

func (s *Server) handleConnectionContext(ctx context.Context, conn net.Conn) {
	baseConn := conn
	stopClose := context.AfterFunc(ctx, func() { _ = baseConn.Close() })
	defer stopClose()

	if s.metrics != nil {
		s.metrics.RecordConnectionOpened()
		defer s.metrics.RecordConnectionClosed()
	}
	defer func() {
		_ = conn.Close()
	}()

	timeouts := s.timeouts.withDefaults()

	reader := bufio.NewReaderSize(conn, 4096)
	session := NewSession()

	if err := writeReply(conn, "220 mailforge.local ESMTP ready"); err != nil {
		return
	}

	for {
		// A command deadline is an inactivity timeout, not a deadline measured
		// from when the TCP connection was first accepted.
		_ = conn.SetReadDeadline(time.Now().Add(timeouts.commandIdle))
		line, err := readSMTPLine(reader, maxLineSize)
		if err != nil {
			if err != io.EOF {
				log.Println("SMTP read error:", err)
			}
			return
		}

		cmd, err := ParseCommand(line)
		if err != nil {
			_ = writeReply(conn, "500 5.5.2 Syntax error")
			continue
		}

		// Never log AUTH arguments: they can contain base64-encoded credentials.
		if cmd.Name != "AUTH" {
			log.Printf("SMTP command: %s", cmd.Name)
		}

		switch cmd.Name {
		case "EHLO":
			if cmd.Arg == "" {
				_ = writeReply(conn, "501 5.5.4 EHLO requires a hostname")
				continue
			}

			session.ResetTransaction()
			session.Hostname = cmd.Arg
			session.ESMTP = true
			_ = writeMultilineReply(conn, s.ehloCapabilities(session))

		case "HELO":
			if cmd.Arg == "" {
				_ = writeReply(conn, "501 5.5.4 HELO requires a hostname")
				continue
			}

			session.ResetTransaction()
			session.Hostname = cmd.Arg
			session.ESMTP = false
			session.State = StateReady
			_ = writeReply(conn, "250 mailforge.local")

		case "STARTTLS":
			if !s.submission {
				_ = writeReply(conn, "502 5.5.1 STARTTLS is not available")
				continue
			}
			if session.TLSActive {
				_ = writeReply(conn, "503 5.5.1 TLS is already active")
				continue
			}
			if !session.ESMTP || session.Hostname == "" || session.State != StateReady {
				_ = writeReply(conn, "503 5.5.1 Issue EHLO before STARTTLS")
				continue
			}
			if cmd.Arg != "" {
				_ = writeReply(conn, "501 5.5.4 STARTTLS takes no arguments")
				continue
			}

			if err := writeReply(conn, "220 2.0.0 Ready to start TLS"); err != nil {
				return
			}

			tlsConn := tls.Server(conn, s.tlsConfig)
			_ = conn.SetDeadline(time.Now().Add(timeouts.tlsHandshake))
			handshakeCtx, cancel := context.WithTimeout(ctx, timeouts.tlsHandshake)
			err := tlsConn.HandshakeContext(handshakeCtx)
			cancel()
			if err != nil {
				log.Printf("SMTP STARTTLS handshake failed: %v", err)
				return
			}

			conn = tlsConn
			reader = bufio.NewReaderSize(conn, 4096)
			_ = conn.SetDeadline(time.Time{})
			session.ResetTransaction()
			session.Hostname = ""
			session.ESMTP = false
			session.TLSActive = true
			session.Authenticated = false
			session.AuthenticatedCredentialID = ""
			session.AuthenticatedEmail = ""
			session.AuthorizedDomains = nil

		case "AUTH":
			if !s.submission {
				_ = writeReply(conn, "502 5.5.1 AUTH is not available")
				continue
			}
			if !session.TLSActive {
				_ = writeReply(conn, "538 5.7.11 Encryption required for requested authentication mechanism")
				continue
			}
			if !session.ESMTP || session.Hostname == "" || session.State != StateReady {
				_ = writeReply(conn, "503 5.5.1 Issue EHLO before AUTH")
				continue
			}
			if session.Authenticated {
				_ = writeReply(conn, "503 5.5.1 Already authenticated")
				continue
			}
			if session.AuthFailures >= maxAuthFailures {
				_ = writeReply(conn, "421 4.7.0 Too many authentication failures")
				return
			}

			_ = conn.SetDeadline(time.Now().Add(timeouts.authentication))
			username, password, authErr := readAuthCredentialsWithTimeout(conn, reader, cmd.Arg, timeouts.authentication)
			_ = conn.SetDeadline(time.Time{})
			if authErr != nil {
				if errors.Is(authErr, errUnsupportedAuthMechanism) {
					_ = writeReply(conn, "504 5.5.4 Unrecognized authentication mechanism")
					continue
				}
				if errors.Is(authErr, errAuthCancelled) {
					_ = writeReply(conn, "501 5.7.0 Authentication cancelled")
				} else {
					_ = writeReply(conn, "501 5.5.2 Invalid authentication exchange")
				}
				continue
			}

			clientIP := remoteIP(conn)
			rateLimitCtx, cancelRateLimit := context.WithTimeout(ctx, timeouts.authentication)
			allowed, rateLimitErr := s.authRateLimiter.Allow(
				rateLimitCtx, clientIP, username,
				s.limits.AuthAttemptsPerIP, s.limits.AuthAttemptsPerUsername, s.limits.AuthWindow,
			)
			cancelRateLimit()
			if rateLimitErr != nil {
				// Fail closed: never bypass authentication throttling when Redis or
				// another configured shared limiter is unavailable.
				log.Printf("SMTP authentication rate limiter unavailable: %v", rateLimitErr)
				_ = writeReply(conn, "454 4.7.0 Temporary authentication rate-limit failure")
				return
			}
			if !allowed {
				_ = writeReply(conn, "454 4.7.0 Too many authentication attempts; try again later")
				return
			}

			select {
			case s.authSlots <- struct{}{}:
			default:
				_ = writeReply(conn, "454 4.7.0 Authentication capacity temporarily exhausted")
				return
			}
			authCtx, cancel := context.WithTimeout(ctx, timeouts.authentication)
			identity, authErr := s.authenticator.Authenticate(authCtx, username, password)
			cancel()
			<-s.authSlots
			if authErr != nil {
				if errors.Is(authErr, ErrInvalidCredentials) {
					if s.metrics != nil {
						s.metrics.RecordAuthentication(false)
					}
					session.AuthFailures++
					_ = writeReply(conn, "535 5.7.8 Authentication credentials invalid")
					if session.AuthFailures >= maxAuthFailures {
						_ = writeReply(conn, "421 4.7.0 Too many authentication failures")
						return
					}
					continue
				}

				log.Printf("SMTP authentication backend error: %v", authErr)
				_ = writeReply(conn, "454 4.7.0 Temporary authentication failure")
				continue
			}

			if _, credentialIDErr := uuid.Parse(identity.CredentialID); credentialIDErr != nil ||
				identity.Username == "" || emailaddr.ValidateMailbox(identity.Email) != nil {
				log.Printf("SMTP authenticator returned an incomplete or invalid identity")
				_ = writeReply(conn, "454 4.7.0 Temporary authentication failure")
				continue
			}

			if s.metrics != nil {
				s.metrics.RecordAuthentication(true)
			}
			session.Authenticated = true
			session.AuthenticatedCredentialID = identity.CredentialID
			session.AuthenticatedEmail = identity.Email
			session.AuthorizedDomains = append([]string(nil), identity.AuthorizedDomains...)
			_ = writeReply(conn, "235 2.7.0 Authentication successful")

		case "MAIL":
			if s.submission {
				if !session.TLSActive {
					_ = writeReply(conn, "530 5.7.0 Must issue STARTTLS first")
					continue
				}
				if !session.Authenticated {
					_ = writeReply(conn, "530 5.7.0 Authentication required")
					continue
				}
			}
			if session.State != StateReady {
				_ = writeReply(conn, "503 5.5.1 Bad sequence of commands")
				continue
			}

			address, ok := parsePath(cmd.Arg, "FROM:")
			if !ok {
				_ = writeReply(conn, "553 5.1.7 Invalid sender address")
				continue
			}
			if s.submission && !emailaddr.IsAuthorizedMailbox(address, session.AuthenticatedEmail, session.AuthorizedDomains) {
				_ = writeReply(conn, "553 5.7.1 Sender address is not authorized for this account")
				continue
			}

			session.Sender = address
			session.Recipients = nil
			session.State = StateMail
			_ = writeReply(conn, "250 2.1.0 Sender accepted")

		case "RCPT":
			if !session.CanReceiveRecipient() {
				_ = writeReply(conn, "503 5.5.1 Need MAIL FROM first")
				continue
			}

			address, ok := parsePath(cmd.Arg, "TO:")
			if !ok {
				_ = writeReply(conn, "553 5.1.3 Invalid recipient address")
				continue
			}

			// Repeated RCPT TO commands are accepted but only the first
			// occurrence is retained for delivery and recipient-limit accounting.
			if session.HasRecipient(address) {
				_ = writeReply(conn, "250 2.1.5 Recipient already accepted")
				continue
			}

			if len(session.Recipients) >= s.limits.MaxRecipients {
				_ = writeReply(conn, "452 4.5.3 Too many recipients")
				continue
			}
			session.Recipients = append(session.Recipients, address)
			session.State = StateRecipient
			_ = writeReply(conn, "250 2.1.5 Recipient accepted")

		case "DATA":
			if session.State != StateRecipient {
				_ = writeReply(conn, "503 5.5.1 Need RCPT TO first")
				continue
			}
			if cmd.Arg != "" {
				_ = writeReply(conn, "501 5.5.4 DATA takes no arguments")
				continue
			}
			select {
			case s.dataSlots <- struct{}{}:
			default:
				_ = writeReply(conn, "452 4.3.1 Too many concurrent message submissions")
				continue
			}

			if err := writeReply(conn, "354 End data with <CRLF>.<CRLF>"); err != nil {
				<-s.dataSlots
				return
			}

			submissionStarted := time.Now()
			// DATA has its own inactivity budget, independent of command reads.
			rawMessage, err := receiveMessage(conn, reader, timeouts.dataIdle)
			_ = conn.SetReadDeadline(time.Time{})
			if err != nil {
				<-s.dataSlots
				if s.metrics != nil {
					s.metrics.RecordSubmission(time.Since(submissionStarted), false)
				}
				var networkErr net.Error
				if errors.As(err, &networkErr) && networkErr.Timeout() {
					_ = writeReply(conn, "421 4.4.2 Timeout waiting for message DATA")
				} else {
					_ = writeReply(conn, "552 5.3.4 Message size exceeds fixed maximum message size")
				}
				session.ResetTransaction()
				return
			}

			session.MessageData = rawMessage
			clientIP := ""
			if s.submission {
				clientIP = remoteIP(conn)
			}
			authenticatedCredentialID := ""
			authenticatedEmail := ""
			var authorizedDomains []string
			if s.submission {
				authenticatedCredentialID = session.AuthenticatedCredentialID
				authenticatedEmail = session.AuthenticatedEmail
				authorizedDomains = append([]string(nil), session.AuthorizedDomains...)
			}
			acceptCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
			stored, err := s.messageAcceptor.Accept(
				acceptCtx,
				message.NewMessage{
					Sender:                    session.Sender,
					AuthenticatedCredentialID: authenticatedCredentialID,
					AuthenticatedEmail:        authenticatedEmail,
					AuthorizedDomains:         authorizedDomains,
					ClientIP:                  clientIP,
					Recipients:                session.Recipients,
					RawMessage:                session.MessageData,
				},
			)
			cancel()
			<-s.dataSlots

			if s.metrics != nil {
				s.metrics.RecordSubmission(time.Since(submissionStarted), err == nil)
			}
			if err != nil {
				log.Printf("Message persistence failed: %v", err)
				session.ResetTransaction()
				switch {
				case errors.Is(err, message.ErrSubmissionQuotaExceeded):
					_ = writeReply(conn, "452 4.7.0 Submission rate limit exceeded; try again later")
				case errors.Is(err, message.ErrInvalidSender):
					_ = writeReply(conn, "554 5.6.0 Invalid sender envelope")
				case errors.Is(err, message.ErrInvalidRecipient):
					_ = writeReply(conn, "554 5.6.0 Invalid recipient envelope")
				case errors.Is(err, message.ErrUnauthorizedSubmissionIdentity):
					_ = writeReply(conn, "554 5.7.1 Sender identity is not authorized for this account")
				case errors.Is(err, message.ErrInvalidMessageFormat):
					_ = writeReply(conn, "554 5.6.0 Message content is not valid RFC 5322/MIME")
				case errors.Is(err, message.ErrMIMEMessageTooLarge):
					_ = writeReply(conn, "552 5.3.4 Decoded MIME content exceeds the configured limit")
				default:
					_ = writeReply(conn, "451 4.3.0 Temporary message storage failure")
				}
				continue
			}

			log.Printf("Message persisted: ID=%s Message-ID=%s", stored.ID, stored.MessageID)
			session.ResetTransaction()
			_ = writeReply(conn, fmt.Sprintf("250 2.0.0 Message accepted: %s", stored.MessageID))

		case "RSET":
			if session.State == StateConnected || session.State == StateClosed {
				_ = writeReply(conn, "503 5.5.1 Bad sequence")
				continue
			}
			session.ResetTransaction()
			_ = writeReply(conn, "250 2.0.0 Transaction reset")

		case "NOOP":
			_ = writeReply(conn, "250 2.0.0 OK")

		case "QUIT":
			session.State = StateClosed
			_ = writeReply(conn, "221 2.0.0 Bye")
			return

		default:
			_ = writeReply(conn, "502 5.5.1 Command not implemented")
		}
	}
}

func (s *Server) ehloCapabilities(session *Session) []string {
	lines := []string{"250-mailforge.local"}
	if s.submission && !session.TLSActive {
		lines = append(lines, "250-STARTTLS")
	}
	if s.submission && session.TLSActive {
		lines = append(lines, "250-AUTH PLAIN LOGIN")
	}
	lines = append(lines, "250 HELP")
	return lines
}

// validateUnauthenticatedListenAddress ensures the legacy unauthenticated
// listener cannot accidentally become a public relay. Requiring a literal
// loopback IP avoids ambiguous hostname resolution and wildcard binds.
func validateUnauthenticatedListenAddress(address string) error {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return fmt.Errorf("invalid SMTP listen address %q: %w", address, err)
	}
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		return fmt.Errorf("%w: %q (use 127.0.0.1 or [::1])", errUnauthenticatedListenerMustBeLocal, address)
	}
	return nil
}

func remoteIP(conn net.Conn) string {
	if conn == nil || conn.RemoteAddr() == nil {
		return "unknown"
	}
	host, _, err := net.SplitHostPort(conn.RemoteAddr().String())
	if err == nil {
		return host
	}
	return conn.RemoteAddr().String()
}

func readAuthCredentials(conn net.Conn, reader *bufio.Reader, argument string) (string, string, error) {
	return readAuthCredentialsWithTimeout(conn, reader, argument, responseWriteTimeout)
}

func readAuthCredentialsWithTimeout(
	conn net.Conn,
	reader *bufio.Reader,
	argument string,
	responseTimeout time.Duration,
) (string, string, error) {
	fields := strings.Fields(argument)
	if len(fields) == 0 || len(fields) > 2 {
		return "", "", errAuthProtocol
	}

	mechanism := strings.ToUpper(fields[0])
	switch mechanism {
	case "PLAIN":
		var response string
		if len(fields) == 2 {
			response = fields[1]
		} else {
			if err := writeReplyWithTimeout(conn, "334 ", responseTimeout); err != nil {
				return "", "", err
			}
			line, err := readSMTPLine(reader, maxLineSize)
			if err != nil {
				return "", "", err
			}
			response = line
		}
		if response == "*" {
			return "", "", errAuthCancelled
		}
		decoded, err := base64.StdEncoding.DecodeString(response)
		if err != nil {
			return "", "", errAuthProtocol
		}
		parts := strings.SplitN(string(decoded), "\x00", 3)
		if len(parts) != 3 || parts[1] == "" || parts[2] == "" {
			return "", "", errAuthProtocol
		}
		if parts[0] != "" && !strings.EqualFold(parts[0], parts[1]) {
			return "", "", errAuthProtocol
		}
		return parts[1], parts[2], nil

	case "LOGIN":
		var username string
		if len(fields) == 2 {
			decoded, err := base64.StdEncoding.DecodeString(fields[1])
			if err != nil {
				return "", "", errAuthProtocol
			}
			username = string(decoded)
		} else {
			if err := writeReplyWithTimeout(conn, "334 VXNlcm5hbWU6", responseTimeout); err != nil {
				return "", "", err
			}
			line, err := readSMTPLine(reader, maxLineSize)
			if err != nil {
				return "", "", err
			}
			if line == "*" {
				return "", "", errAuthCancelled
			}
			decoded, err := base64.StdEncoding.DecodeString(line)
			if err != nil {
				return "", "", errAuthProtocol
			}
			username = string(decoded)
		}

		if username == "" {
			return "", "", errAuthProtocol
		}
		if err := writeReplyWithTimeout(conn, "334 UGFzc3dvcmQ6", responseTimeout); err != nil {
			return "", "", err
		}
		passwordLine, err := readSMTPLine(reader, maxLineSize)
		if err != nil {
			return "", "", err
		}
		if passwordLine == "*" {
			return "", "", errAuthCancelled
		}
		passwordBytes, err := base64.StdEncoding.DecodeString(passwordLine)
		if err != nil || len(passwordBytes) == 0 {
			return "", "", errAuthProtocol
		}
		return username, string(passwordBytes), nil

	default:
		return "", "", fmt.Errorf("%w: %s", errUnsupportedAuthMechanism, mechanism)
	}
}

func readSMTPLine(reader *bufio.Reader, limit int) (string, error) {
	var line []byte
	for {
		part, err := reader.ReadSlice('\n')
		if len(line)+len(part) > limit {
			return "", fmt.Errorf("SMTP line too long")
		}
		line = append(line, part...)
		if err == nil {
			if len(line) < 2 || line[len(line)-2] != '\r' {
				return "", fmt.Errorf("invalid line ending")
			}
			return string(line[:len(line)-2]), nil
		}
		if err != bufio.ErrBufferFull {
			return "", err
		}
	}
}

func receiveMessage(conn net.Conn, reader *bufio.Reader, idleTimeout time.Duration) ([]byte, error) {
	var message []byte
	for {
		_ = conn.SetReadDeadline(time.Now().Add(idleTimeout))
		line, err := readSMTPLine(reader, maxLineSize)
		if err != nil {
			return nil, err
		}
		if line == "." {
			return message, nil
		}
		if strings.HasPrefix(line, "..") {
			line = line[1:]
		}
		if len(message)+len(line)+2 > maxMessageSize {
			return nil, fmt.Errorf("message too large")
		}
		message = append(message, line...)
		message = append(message, '\r', '\n')
	}
}

func parsePath(arg, prefix string) (string, bool) {
	if len(arg) < len(prefix) || !strings.EqualFold(arg[:len(prefix)], prefix) {
		return "", false
	}
	path := strings.TrimSpace(arg[len(prefix):])
	if len(path) < 2 || path[0] != '<' || path[len(path)-1] != '>' {
		return "", false
	}
	address := path[1 : len(path)-1]
	if address == "" {
		return "", strings.EqualFold(prefix, "FROM:")
	}
	if strings.ContainsAny(address, "\x00\r\n<>") {
		return "", false
	}
	if strings.EqualFold(prefix, "FROM:") {
		if emailaddr.ValidateReversePath(address) != nil {
			return "", false
		}
	} else if emailaddr.ValidateMailbox(address) != nil {
		return "", false
	}
	return address, true
}

func writeReply(conn net.Conn, reply string) error {
	return writeReplyWithTimeout(conn, reply, responseWriteTimeout)
}

func writeReplyWithTimeout(conn net.Conn, reply string, timeout time.Duration) error {
	if timeout > 0 {
		if err := conn.SetWriteDeadline(time.Now().Add(timeout)); err != nil {
			return fmt.Errorf("set SMTP response write deadline: %w", err)
		}
	}

	_, writeErr := fmt.Fprintf(conn, "%s\r\n", reply)
	if timeout <= 0 {
		return writeErr
	}

	clearErr := conn.SetWriteDeadline(time.Time{})
	if writeErr != nil {
		return writeErr
	}
	if clearErr != nil {
		return fmt.Errorf("clear SMTP response write deadline: %w", clearErr)
	}
	return nil
}

func writeMultilineReply(conn net.Conn, replies []string) error {
	for _, reply := range replies {
		if err := writeReply(conn, reply); err != nil {
			return err
		}
	}
	return nil
}
