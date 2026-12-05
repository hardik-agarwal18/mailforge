// Package bounce creates and verifies per-attempt VERP return paths.
package bounce

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/google/uuid"

	"mailforge/internal/emailaddr"
)

const (
	macBytes           = 16
	legacyVersion      = "mailforge-verp-v1:"
	attemptVersion     = "mailforge-verp-v2:"
	maxAttemptNumber   = 1<<31 - 1
	maxAttemptTokenLen = 6
)

type Generator struct {
	domain string
	key    []byte
}

type RecipientIdentity struct {
	RecipientID   string
	AttemptNumber int
	Legacy        bool
}

func NewGenerator(domain string, key []byte) (*Generator, error) {
	domain = strings.ToLower(strings.TrimSuffix(strings.TrimSpace(domain), "."))

	if _, err := emailaddr.ParseMailbox("bounce-check@" + domain); err != nil {
		return nil, fmt.Errorf("invalid bounce domain: %w", err)
	}
	if len(key) < 32 {
		return nil, errors.New("bounce HMAC key must contain at least 32 bytes")
	}

	return &Generator{
		domain: domain,
		key:    append([]byte(nil), key...),
	}, nil
}

// AddressForRecipient generates the legacy recipient-only VERP format.
// Keep this method for compatibility with previously generated addresses.
// New delivery attempts must use AddressForAttempt.
func (g *Generator) AddressForRecipient(recipientID string) (string, error) {
	if g == nil {
		return "", errors.New("bounce address generator is not configured")
	}

	id, err := uuid.Parse(recipientID)
	if err != nil {
		return "", fmt.Errorf("invalid recipient ID: %w", err)
	}

	compactID := hex.EncodeToString(id[:])
	tag := g.sign(legacyVersion + compactID)

	local := "b+" + compactID + "." +
		base64.RawURLEncoding.EncodeToString(tag)

	address := local + "@" + g.domain
	if err := emailaddr.ValidateMailbox(address); err != nil {
		return "", fmt.Errorf("generated invalid VERP address: %w", err)
	}

	return address, nil
}

// AddressForAttempt generates a signed VERP address scoped to one delivery
// attempt. The base36 attempt number keeps the local-part within SMTP's
// 64-octet limit, including the maximum PostgreSQL INTEGER value.
func (g *Generator) AddressForAttempt(
	recipientID string,
	attemptNumber int,
) (string, error) {
	if g == nil {
		return "", errors.New("bounce address generator is not configured")
	}
	if attemptNumber <= 0 || attemptNumber > maxAttemptNumber {
		return "", fmt.Errorf("invalid delivery attempt number: %d", attemptNumber)
	}

	id, err := uuid.Parse(recipientID)
	if err != nil {
		return "", fmt.Errorf("invalid recipient ID: %w", err)
	}

	compactID := hex.EncodeToString(id[:])
	attemptToken := strconv.FormatInt(int64(attemptNumber), 36)

	if len(attemptToken) > maxAttemptTokenLen {
		return "", errors.New("delivery attempt token exceeds VERP limit")
	}

	payload := compactID + "." + attemptToken
	tag := g.sign(attemptVersion + payload)

	local := "b+" + payload + "." +
		base64.RawURLEncoding.EncodeToString(tag)

	if len(local) > 64 {
		return "", errors.New("generated VERP local-part exceeds 64 octets")
	}

	address := local + "@" + g.domain
	if err := emailaddr.ValidateMailbox(address); err != nil {
		return "", fmt.Errorf("generated invalid VERP address: %w", err)
	}

	return address, nil
}

// DecodeAddress verifies a legacy or attempt-scoped VERP address.
func (g *Generator) DecodeAddress(address string) (RecipientIdentity, error) {
	if g == nil {
		return RecipientIdentity{}, errors.New("bounce address generator is not configured")
	}

	mailbox, err := emailaddr.ParseMailbox(address)
	if err != nil {
		return RecipientIdentity{}, fmt.Errorf("invalid bounce recipient: %w", err)
	}
	if !strings.EqualFold(mailbox.Domain, g.domain) {
		return RecipientIdentity{}, errors.New("bounce recipient domain does not match configured domain")
	}
	if !strings.HasPrefix(mailbox.Local, "b+") {
		return RecipientIdentity{}, errors.New("bounce recipient has an invalid VERP prefix")
	}

	parts := strings.Split(strings.TrimPrefix(mailbox.Local, "b+"), ".")
	if len(parts) != 2 && len(parts) != 3 {
		return RecipientIdentity{}, errors.New("bounce recipient has an invalid VERP token")
	}

	compactID := parts[0]
	if len(compactID) != 32 {
		return RecipientIdentity{}, errors.New("bounce recipient has an invalid recipient identifier")
	}

	idBytes, err := hex.DecodeString(compactID)
	if err != nil || len(idBytes) != 16 {
		return RecipientIdentity{}, errors.New("bounce recipient contains an invalid recipient identifier")
	}

	var (
		attemptNumber int
		legacy        bool
		signingInput  string
		signature     string
	)

	switch len(parts) {
	case 2:
		// V1 has no attempt correlation. It remains verifiable, but callers
		// must not use it to mutate the state of a particular attempt.
		legacy = true
		signingInput = legacyVersion + compactID
		signature = parts[1]

	case 3:
		attemptToken := parts[1]
		if attemptToken == "" || len(attemptToken) > maxAttemptTokenLen {
			return RecipientIdentity{}, errors.New("bounce recipient has an invalid attempt number")
		}

		parsed, err := strconv.ParseInt(attemptToken, 36, 32)
		if err != nil || parsed <= 0 || parsed > maxAttemptNumber {
			return RecipientIdentity{}, errors.New("bounce recipient has an invalid attempt number")
		}
		if strconv.FormatInt(parsed, 36) != attemptToken {
			return RecipientIdentity{}, errors.New("bounce recipient has a non-canonical attempt number")
		}

		attemptNumber = int(parsed)
		signingInput = attemptVersion + compactID + "." + attemptToken
		signature = parts[2]
	}

	providedTag, err := base64.RawURLEncoding.DecodeString(signature)
	if err != nil || len(providedTag) != macBytes {
		return RecipientIdentity{}, errors.New("bounce recipient contains an invalid signature")
	}

	expectedTag := g.sign(signingInput)
	if !hmac.Equal(providedTag, expectedTag) {
		return RecipientIdentity{}, errors.New("bounce recipient signature is invalid")
	}

	id, err := uuid.FromBytes(idBytes)
	if err != nil {
		return RecipientIdentity{}, fmt.Errorf("decode recipient identifier: %w", err)
	}

	return RecipientIdentity{
		RecipientID:   id.String(),
		AttemptNumber: attemptNumber,
		Legacy:        legacy,
	}, nil
}

// RecipientID remains available to callers that only need to verify the
// recipient portion of a VERP address.
func (g *Generator) RecipientID(address string) (string, error) {
	identity, err := g.DecodeAddress(address)
	if err != nil {
		return "", err
	}
	return identity.RecipientID, nil
}

func (g *Generator) Domain() string {
	return g.domain
}

func (g *Generator) sign(value string) []byte {
	mac := hmac.New(sha256.New, g.key)
	_, _ = mac.Write([]byte(value))
	return mac.Sum(nil)[:macBytes]
}

// DecodeHexKey parses the deployment representation used by
// SMTP_BOUNCE_HMAC_SECRET. The decoded secret must be at least 32 bytes.
func DecodeHexKey(value string) ([]byte, error) {
	key, err := hex.DecodeString(strings.TrimSpace(value))
	if err != nil {
		return nil, fmt.Errorf("decode bounce HMAC secret as hex: %w", err)
	}
	if len(key) < 32 {
		return nil, errors.New("bounce HMAC secret must decode to at least 32 bytes")
	}
	return key, nil
}
