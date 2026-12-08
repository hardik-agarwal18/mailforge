// Package bounce creates and verifies per-recipient VERP return paths.
// The token contains a recipient identifier authenticated with an HMAC so a
// DSN can be correlated without storing a separate token column per recipient.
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
	macBytes             = 16 // 128-bit tag.
	legacyVersion        = "mailforge-verp-v1:"
	attemptVersion       = "mailforge-verp-v2:"
	maxVERPAttempt int64 = 9_999_999_999 // Keeps the generated local-part below 64 octets.
)

type Generator struct {
	domain string
	key    []byte
}

func NewGenerator(domain string, key []byte) (*Generator, error) {
	domain = strings.ToLower(strings.TrimSuffix(strings.TrimSpace(domain), "."))
	if _, err := emailaddr.ParseMailbox("bounce-check@" + domain); err != nil {
		return nil, fmt.Errorf("invalid bounce domain: %w", err)
	}
	if len(key) < 32 {
		return nil, errors.New("bounce HMAC key must contain at least 32 bytes")
	}
	return &Generator{domain: domain, key: append([]byte(nil), key...)}, nil
}

// AddressForRecipient returns the legacy recipient-scoped VERP address. It is
// retained so existing queued mail and previously generated addresses remain
// verifiable during the compatibility window. New deliveries must use
// AddressForAttempt so a delayed DSN cannot be applied to a later retry.
func (g *Generator) AddressForRecipient(recipientID string) (string, error) {
	if g == nil {
		return "", errors.New("bounce address generator is not configured")
	}
	id, err := uuid.Parse(recipientID)
	if err != nil {
		return "", fmt.Errorf("invalid recipient ID: %w", err)
	}
	compactID := hex.EncodeToString(id[:])
	tag := g.signLegacy(compactID)
	local := "b+" + compactID + "." + base64.RawURLEncoding.EncodeToString(tag)
	address := local + "@" + g.domain
	if err := emailaddr.ValidateMailbox(address); err != nil {
		return "", fmt.Errorf("generated invalid VERP address: %w", err)
	}
	return address, nil
}

// AddressForAttempt returns a unique, deterministic VERP return-path for one
// recipient delivery attempt. The UUID is base64url encoded to leave enough
// room for the attempt number and a 128-bit HMAC within SMTP's 64-octet
// local-part limit.
func (g *Generator) AddressForAttempt(recipientID string, attemptNumber int) (string, error) {
	if g == nil {
		return "", errors.New("bounce address generator is not configured")
	}
	id, err := uuid.Parse(recipientID)
	if err != nil {
		return "", fmt.Errorf("invalid recipient ID: %w", err)
	}
	if attemptNumber < 1 || int64(attemptNumber) > maxVERPAttempt {
		return "", fmt.Errorf("attempt number must be between 1 and %d", maxVERPAttempt)
	}
	compactID := base64.RawURLEncoding.EncodeToString(id[:])
	attemptText := strconv.Itoa(attemptNumber)
	tag := g.signAttempt(compactID, attemptText)
	local := "b+" + compactID + "." + attemptText + "." + base64.RawURLEncoding.EncodeToString(tag)
	address := local + "@" + g.domain
	if err := emailaddr.ValidateMailbox(address); err != nil {
		return "", fmt.Errorf("generated invalid attempt VERP address: %w", err)
	}
	return address, nil
}

// RecipientID verifies either a legacy or attempt-scoped VERP return-path
// and extracts its recipient UUID.
func (g *Generator) RecipientID(address string) (string, error) {
	recipientID, _, _, err := g.RecipientAttempt(address)
	return recipientID, err
}

// RecipientAttempt verifies a VERP return-path. Legacy v1 addresses return
// attemptNumber=0 and legacy=true because they do not identify a send attempt.
func (g *Generator) RecipientAttempt(address string) (recipientID string, attemptNumber int, legacy bool, err error) {
	if g == nil {
		return "", 0, false, errors.New("bounce address generator is not configured")
	}
	mailbox, err := emailaddr.ParseMailbox(address)
	if err != nil {
		return "", 0, false, fmt.Errorf("invalid bounce recipient: %w", err)
	}
	if !strings.EqualFold(mailbox.Domain, g.domain) {
		return "", 0, false, errors.New("bounce recipient domain does not match configured domain")
	}
	if !strings.HasPrefix(mailbox.Local, "b+") {
		return "", 0, false, errors.New("bounce recipient has an invalid VERP prefix")
	}
	parts := strings.Split(strings.TrimPrefix(mailbox.Local, "b+"), ".")
	switch len(parts) {
	case 2:
		// v1 used a hexadecimal UUID and a recipient-only HMAC.
		if len(parts[0]) != 32 {
			return "", 0, true, errors.New("bounce recipient has an invalid legacy VERP token")
		}
		idBytes, decodeErr := hex.DecodeString(parts[0])
		if decodeErr != nil || len(idBytes) != 16 {
			return "", 0, true, errors.New("bounce recipient contains an invalid legacy recipient identifier")
		}
		providedTag, decodeErr := base64.RawURLEncoding.DecodeString(parts[1])
		if decodeErr != nil || len(providedTag) != macBytes {
			return "", 0, true, errors.New("bounce recipient contains an invalid legacy signature")
		}
		expectedTag := g.signLegacy(parts[0])
		if !hmac.Equal(providedTag, expectedTag) {
			return "", 0, true, errors.New("bounce recipient legacy signature is invalid")
		}
		id, parseErr := uuid.FromBytes(idBytes)
		if parseErr != nil {
			return "", 0, true, fmt.Errorf("decode legacy recipient identifier: %w", parseErr)
		}
		return id.String(), 0, true, nil

	case 3:
		// v2 carries the attempt number so late reports cannot overwrite a
		// later retry's state or release that retry's active lease.
		idBytes, decodeErr := base64.RawURLEncoding.DecodeString(parts[0])
		if decodeErr != nil || len(idBytes) != 16 {
			return "", 0, false, errors.New("bounce recipient contains an invalid recipient identifier")
		}
		attempt64, parseErr := strconv.ParseInt(parts[1], 10, 64)
		maxInt := int64(int(^uint(0) >> 1))
		if parseErr != nil || attempt64 < 1 || attempt64 > maxVERPAttempt || attempt64 > maxInt || strconv.FormatInt(attempt64, 10) != parts[1] {
			return "", 0, false, errors.New("bounce recipient contains an invalid attempt number")
		}
		providedTag, decodeErr := base64.RawURLEncoding.DecodeString(parts[2])
		if decodeErr != nil || len(providedTag) != macBytes {
			return "", 0, false, errors.New("bounce recipient contains an invalid signature")
		}
		expectedTag := g.signAttempt(parts[0], parts[1])
		if !hmac.Equal(providedTag, expectedTag) {
			return "", 0, false, errors.New("bounce recipient signature is invalid")
		}
		id, parseErr := uuid.FromBytes(idBytes)
		if parseErr != nil {
			return "", 0, false, fmt.Errorf("decode recipient identifier: %w", parseErr)
		}
		return id.String(), int(attempt64), false, nil

	default:
		return "", 0, false, errors.New("bounce recipient has an invalid VERP token")
	}
}

func (g *Generator) Domain() string { return g.domain }

func (g *Generator) signLegacy(compactID string) []byte {
	mac := hmac.New(sha256.New, g.key)
	_, _ = mac.Write([]byte(legacyVersion + compactID))
	return mac.Sum(nil)[:macBytes]
}

func (g *Generator) signAttempt(compactID, attempt string) []byte {
	mac := hmac.New(sha256.New, g.key)
	_, _ = mac.Write([]byte(attemptVersion + compactID + ":" + attempt))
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
