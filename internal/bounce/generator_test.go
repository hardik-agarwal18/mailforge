package bounce

import (
	"strings"
	"testing"

	"github.com/google/uuid"
)

func testGenerator(t *testing.T) *Generator {
	t.Helper()
	g, err := NewGenerator("Bounces.Example.com", []byte(strings.Repeat("k", 32)))
	if err != nil {
		t.Fatal(err)
	}
	return g
}

func TestGeneratorRoundTrip(t *testing.T) {
	g := testGenerator(t)
	id := uuid.NewString()
	address, err := g.AddressForRecipient(id)
	if err != nil {
		t.Fatal(err)
	}
	local, domain, _ := strings.Cut(address, "@")
	got, err := g.RecipientID(local + "@" + strings.ToUpper(domain))
	if err != nil {
		t.Fatal(err)
	}
	if got != id {
		t.Fatalf("RecipientID() = %s, want %s", got, id)
	}
}

func TestGeneratorRejectsTamperingAndWrongDomain(t *testing.T) {
	g := testGenerator(t)
	address, err := g.AddressForRecipient(uuid.NewString())
	if err != nil {
		t.Fatal(err)
	}
	local, domain, _ := strings.Cut(address, "@")
	// Change the first signature character, guaranteeing the token changes.
	// Mutating the final base64url character is not reliable: for a 16-byte
	// tag, only two bits are significant in that character, and replacing it
	// with 'A' can leave an existing 'A' unchanged.
	identity, signature, ok := strings.Cut(strings.TrimPrefix(local, "b+"), ".")
	if !ok || identity == "" || signature == "" {
		t.Fatalf("generated VERP local-part has unexpected format: %q", local)
	}
	sig := []byte(signature)
	if sig[0] == 'A' {
		sig[0] = 'B'
	} else {
		sig[0] = 'A'
	}
	mutated := "b+" + identity + "." + string(sig) + "@" + domain
	if _, err := g.RecipientID(mutated); err == nil {
		t.Fatal("tampered token accepted")
	}
	if _, err := g.RecipientID(strings.Replace(address, domain, "other.example.com", 1)); err == nil {
		t.Fatal("wrong domain accepted")
	}
}

func TestGeneratorRejectsWeakSecret(t *testing.T) {
	if _, err := NewGenerator("example.com", []byte("short")); err == nil {
		t.Fatal("weak secret accepted")
	}
}

func TestAttemptScopedGeneratorRoundTripAndCompatibility(t *testing.T) {
	g := testGenerator(t)
	id := uuid.NewString()

	legacyAddress, err := g.AddressForRecipient(id)
	if err != nil {
		t.Fatal(err)
	}
	legacyID, legacyAttempt, legacy, err := g.RecipientAttempt(legacyAddress)
	if err != nil {
		t.Fatalf("RecipientAttempt(legacy) error: %v", err)
	}
	if legacyID != id || legacyAttempt != 0 || !legacy {
		t.Fatalf("legacy decode = (%q, %d, %t), want (%q, 0, true)", legacyID, legacyAttempt, legacy, id)
	}

	first, err := g.AddressForAttempt(id, 1)
	if err != nil {
		t.Fatal(err)
	}
	second, err := g.AddressForAttempt(id, 2)
	if err != nil {
		t.Fatal(err)
	}
	if first == second {
		t.Fatal("different attempts generated the same VERP address")
	}
	local, _, _ := strings.Cut(first, "@")
	if len(local) > 64 {
		t.Fatalf("VERP local-part length = %d, exceeds SMTP limit", len(local))
	}

	gotID, gotAttempt, isLegacy, err := g.RecipientAttempt(first)
	if err != nil {
		t.Fatalf("RecipientAttempt(v2) error: %v", err)
	}
	if gotID != id || gotAttempt != 1 || isLegacy {
		t.Fatalf("attempt decode = (%q, %d, %t), want (%q, 1, false)", gotID, gotAttempt, isLegacy, id)
	}
	if got, err := g.RecipientID(second); err != nil || got != id {
		t.Fatalf("RecipientID(v2) = (%q, %v), want recipient %q", got, err, id)
	}
}

func TestAttemptScopedGeneratorRejectsTamperingAndInvalidAttempts(t *testing.T) {
	g := testGenerator(t)
	id := uuid.NewString()
	address, err := g.AddressForAttempt(id, 17)
	if err != nil {
		t.Fatal(err)
	}
	local, domain, _ := strings.Cut(address, "@")
	parts := strings.Split(strings.TrimPrefix(local, "b+"), ".")
	if len(parts) != 3 {
		t.Fatalf("attempt VERP has %d components, want 3", len(parts))
	}
	parts[1] = "18"
	tampered := "b+" + strings.Join(parts, ".") + "@" + domain
	if _, _, _, err := g.RecipientAttempt(tampered); err == nil {
		t.Fatal("attempt-number tampering was accepted")
	}
	if _, err := g.AddressForAttempt(id, 0); err == nil {
		t.Fatal("zero attempt number was accepted")
	}
	tooLargeAttempt := maxVERPAttempt + 1
	if _, err := g.AddressForAttempt(id, int(tooLargeAttempt)); err == nil {
		t.Fatal("attempt number exceeding local-part bound was accepted")
	}
}
