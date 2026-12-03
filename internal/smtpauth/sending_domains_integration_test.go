package smtpauth

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestIntegrationVerifySendingDomainCannotAuthorizeRemovedClaim(t *testing.T) {
	db := integrationSendingDomainPostgres(t)
	repository := NewRepository(db)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	createSendingDomainTestCredential(t, ctx, db, "domain-owner")
	claim, err := repository.AddSendingDomain(ctx, "domain-owner", "example.test")
	if err != nil {
		t.Fatalf("add sending domain: %v", err)
	}

	resolver := &gatedTXTResolver{
		started: make(chan struct{}, 1),
		release: make(chan struct{}),
		records: []string{claim.VerificationToken},
	}
	verifyDone := make(chan error, 1)
	go func() {
		_, verifyErr := repository.VerifySendingDomain(ctx, "domain-owner", claim.Domain, resolver)
		verifyDone <- verifyErr
	}()

	select {
	case <-resolver.started:
	case <-ctx.Done():
		t.Fatal("verification did not reach DNS lookup")
	}

	if err := repository.RemoveSendingDomain(ctx, "domain-owner", claim.Domain); err != nil {
		t.Fatalf("remove sending domain during DNS lookup: %v", err)
	}
	close(resolver.release)

	if err := <-verifyDone; !errors.Is(err, ErrSendingDomainChanged) {
		t.Fatalf("verification after concurrent removal error = %v, want ErrSendingDomainChanged", err)
	}

	domains, err := repository.ListSendingDomains(ctx, "domain-owner")
	if err != nil {
		t.Fatalf("list domains after removal: %v", err)
	}
	if len(domains) != 0 {
		t.Fatalf("domain claims after removal = %#v, want none", domains)
	}
}

func TestIntegrationVerifySendingDomainCannotAuthorizeReplacementClaim(t *testing.T) {
	db := integrationSendingDomainPostgres(t)
	repository := NewRepository(db)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	createSendingDomainTestCredential(t, ctx, db, "original-owner")
	createSendingDomainTestCredential(t, ctx, db, "replacement-owner")

	original, err := repository.AddSendingDomain(ctx, "original-owner", "example.test")
	if err != nil {
		t.Fatalf("add original sending domain: %v", err)
	}
	if _, err := repository.VerifySendingDomain(ctx, "replacement-owner", original.Domain, staticTXTResolver{original.VerificationToken}); !errors.Is(err, ErrSendingDomainNotFound) {
		t.Fatalf("verification by a different credential error = %v, want ErrSendingDomainNotFound", err)
	}

	resolver := &gatedTXTResolver{
		started: make(chan struct{}, 1),
		release: make(chan struct{}),
		records: []string{original.VerificationToken},
	}
	verifyDone := make(chan error, 1)
	go func() {
		_, verifyErr := repository.VerifySendingDomain(ctx, "original-owner", original.Domain, resolver)
		verifyDone <- verifyErr
	}()

	select {
	case <-resolver.started:
	case <-ctx.Done():
		t.Fatal("verification did not reach DNS lookup")
	}

	if err := repository.RemoveSendingDomain(ctx, "original-owner", original.Domain); err != nil {
		t.Fatalf("remove original claim during DNS lookup: %v", err)
	}
	replacement, err := repository.AddSendingDomain(ctx, "replacement-owner", original.Domain)
	if err != nil {
		t.Fatalf("add replacement claim: %v", err)
	}
	if replacement.VerificationToken == original.VerificationToken {
		t.Fatal("replacement claim unexpectedly reused the original verification token")
	}

	close(resolver.release)
	if err := <-verifyDone; !errors.Is(err, ErrSendingDomainChanged) {
		t.Fatalf("stale verification error = %v, want ErrSendingDomainChanged", err)
	}

	// The old owner cannot address the replacement row, and publishing the old
	// token cannot verify the new owner's claim.
	if _, err := repository.VerifySendingDomain(ctx, "original-owner", original.Domain, staticTXTResolver{original.VerificationToken}); !errors.Is(err, ErrSendingDomainNotFound) {
		t.Fatalf("verification by former owner error = %v, want ErrSendingDomainNotFound", err)
	}
	if _, err := repository.VerifySendingDomain(ctx, "replacement-owner", replacement.Domain, staticTXTResolver{original.VerificationToken}); !errors.Is(err, ErrDomainVerificationFailed) {
		t.Fatalf("verification of replacement with old token error = %v, want ErrDomainVerificationFailed", err)
	}

	domains, err := repository.ListSendingDomains(ctx, "replacement-owner")
	if err != nil {
		t.Fatalf("list replacement owner's domains: %v", err)
	}
	if len(domains) != 1 {
		t.Fatalf("replacement owner's domains = %#v, want one claim", domains)
	}
	if domains[0].VerificationToken != replacement.VerificationToken {
		t.Fatalf("replacement token = %q, want %q", domains[0].VerificationToken, replacement.VerificationToken)
	}
	if domains[0].VerifiedAt != nil {
		t.Fatalf("replacement claim verified_at = %v, want nil", domains[0].VerifiedAt)
	}
}

func TestIntegrationVerifySendingDomainAllowsConcurrentVerifications(t *testing.T) {
	db := integrationSendingDomainPostgres(t)
	repository := NewRepository(db)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	createSendingDomainTestCredential(t, ctx, db, "concurrent-owner")
	claim, err := repository.AddSendingDomain(ctx, "concurrent-owner", "example.test")
	if err != nil {
		t.Fatalf("add sending domain: %v", err)
	}

	const verifications = 12
	start := make(chan struct{})
	errs := make(chan error, verifications)
	var workers sync.WaitGroup
	for i := 0; i < verifications; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			<-start
			_, verifyErr := repository.VerifySendingDomain(ctx, "concurrent-owner", claim.Domain, staticTXTResolver{claim.VerificationToken})
			errs <- verifyErr
		}()
	}
	close(start)
	workers.Wait()
	close(errs)

	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent verification failed: %v", err)
		}
	}

	domains, err := repository.ListSendingDomains(ctx, "concurrent-owner")
	if err != nil {
		t.Fatalf("list verified sending domains: %v", err)
	}
	if len(domains) != 1 || domains[0].VerifiedAt == nil {
		t.Fatalf("domain state after concurrent verification = %#v, want one verified claim", domains)
	}
}

type gatedTXTResolver struct {
	started chan struct{}
	release chan struct{}
	records []string
}

func (r *gatedTXTResolver) LookupTXT(ctx context.Context, _ string) ([]string, error) {
	select {
	case r.started <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	select {
	case <-r.release:
		return append([]string(nil), r.records...), nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

type staticTXTResolver []string

func (r staticTXTResolver) LookupTXT(context.Context, string) ([]string, error) {
	return append([]string(nil), r...), nil
}

func createSendingDomainTestCredential(t *testing.T, ctx context.Context, db *pgxpool.Pool, username string) {
	t.Helper()
	_, err := db.Exec(ctx, `
		INSERT INTO smtp_credentials (username, email_address, password_hash)
		VALUES ($1, $2, 'integration-test-hash')
	`, username, username+"@example.test")
	if err != nil {
		t.Fatalf("create SMTP credential %q: %v", username, err)
	}
}

func integrationSendingDomainPostgres(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := strings.TrimSpace(os.Getenv("MAILFORGE_TEST_DATABASE_URL"))
	if dsn == "" {
		t.Skip("set MAILFORGE_TEST_DATABASE_URL to run PostgreSQL integration tests")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	admin, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("connect integration PostgreSQL admin pool: %v", err)
	}
	schema := "mailforge_smtpauth_test_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		admin.Close()
		t.Fatalf("create isolated PostgreSQL schema: %v", err)
	}

	config, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		_, _ = admin.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE")
		admin.Close()
		t.Fatalf("parse integration PostgreSQL config: %v", err)
	}
	if config.ConnConfig.RuntimeParams == nil {
		config.ConnConfig.RuntimeParams = make(map[string]string)
	}
	config.ConnConfig.RuntimeParams["search_path"] = schema
	config.MaxConns = 4

	db, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		_, _ = admin.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE")
		admin.Close()
		t.Fatalf("connect isolated PostgreSQL pool: %v", err)
	}
	if err := db.Ping(ctx); err != nil {
		db.Close()
		_, _ = admin.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE")
		admin.Close()
		t.Fatalf("ping isolated PostgreSQL pool: %v", err)
	}

	t.Cleanup(func() {
		db.Close()
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cleanupCancel()
		if _, err := admin.Exec(cleanupCtx, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Errorf("drop integration schema %s: %v", schema, err)
		}
		admin.Close()
	})

	migrationFiles, err := filepath.Glob(filepath.Join("..", "..", "migrations", "*.sql"))
	if err != nil {
		t.Fatalf("list migrations: %v", err)
	}
	sort.Strings(migrationFiles)
	for _, filename := range migrationFiles {
		contents, err := os.ReadFile(filename)
		if err != nil {
			t.Fatalf("read migration %s: %v", filename, err)
		}
		parts := strings.SplitN(string(contents), "-- +goose Up", 2)
		if len(parts) != 2 {
			t.Fatalf("migration %s has no Goose Up section", filename)
		}
		upSQL := strings.SplitN(parts[1], "-- +goose Down", 2)[0]
		if _, err := db.Exec(ctx, upSQL); err != nil {
			t.Fatalf("apply migration %s: %v", filepath.Base(filename), err)
		}
	}

	return db
}
