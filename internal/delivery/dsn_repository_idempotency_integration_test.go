package delivery

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"mailforge/internal/bounce"
	"mailforge/internal/dsn"
)

func TestIntegrationProcessDSNAcknowledgesPreviouslyProcessedLegacyMalformedReport(t *testing.T) {
	db := integrationPostgres(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	recipientID, _ := integrationCreateRecipient(t, ctx, db)
	generator := issue10BounceGenerator(t)
	verp, err := generator.AddressForRecipient(recipientID)
	if err != nil {
		t.Fatal(err)
	}
	rawReport := issue10LegacyMalformedReport()
	if _, err := dsn.Parse(rawReport); !errors.Is(err, dsn.ErrInvalidReport) {
		t.Fatalf("legacy fixture parse error = %v, want ErrInvalidReport", err)
	}

	reportID := issue10SeedProcessedReport(t, ctx, db, recipientID, rawReport)
	if _, err := db.Exec(ctx, `
        UPDATE recipients
        SET status = 'bounced', bounced_at = NOW(), last_enhanced_status_code = '5.1.1'
        WHERE id = $1::uuid
    `, recipientID); err != nil {
		t.Fatalf("seed previously committed recipient state: %v", err)
	}
	if _, err := db.Exec(ctx, `
        INSERT INTO delivery_status_events (
            recipient_id, from_status, to_status, event_type,
            enhanced_status_code, diagnostic, remote_host
        )
        VALUES ($1::uuid, 'pending', 'bounced', 'dsn_failed', '5.1.1', 'legacy DSN', 'mx.example.net')
    `, recipientID); err != nil {
		t.Fatalf("seed existing DSN status event: %v", err)
	}
	if _, err := db.Exec(ctx, `
        INSERT INTO recipient_suppressions (
            email, mailbox_key, reason, source, source_dsn_report_id, diagnostic
        )
        VALUES ('recipient@example.test', 'recipient@example.test', 'hard_bounce', 'dsn', $1::uuid, 'legacy DSN')
    `, reportID); err != nil {
		t.Fatalf("seed existing suppression: %v", err)
	}

	result, err := NewRepository(db).ProcessDSN(ctx, generator, verp, rawReport)
	if err != nil {
		t.Fatalf("ProcessDSN retry of previously committed malformed report: %v", err)
	}
	if !result.Duplicate || result.Action != "failed" || result.Status != "5.1.1" {
		t.Fatalf("duplicate result = %#v, want stored failed/5.1.1 duplicate", result)
	}

	var events, suppressions int
	if err := db.QueryRow(ctx, `
        SELECT COUNT(*)::integer FROM delivery_status_events WHERE recipient_id = $1::uuid
    `, recipientID).Scan(&events); err != nil {
		t.Fatalf("count recipient status events: %v", err)
	}
	if err := db.QueryRow(ctx, `
        SELECT COUNT(*)::integer FROM recipient_suppressions WHERE mailbox_key = 'recipient@example.test'
    `).Scan(&suppressions); err != nil {
		t.Fatalf("count recipient suppressions: %v", err)
	}
	var storedSuppressionReportID string
	if err := db.QueryRow(ctx, `
        SELECT source_dsn_report_id::text
        FROM recipient_suppressions
        WHERE mailbox_key = 'recipient@example.test'
    `).Scan(&storedSuppressionReportID); err != nil {
		t.Fatalf("read existing suppression source: %v", err)
	}
	if events != 1 || suppressions != 1 || storedSuppressionReportID != reportID {
		t.Fatalf("retry side effects: events=%d suppressions=%d source_report=%q; want 1, 1, %q", events, suppressions, storedSuppressionReportID, reportID)
	}
}

func TestIntegrationProcessDSNRejectsUnprocessedMalformedReport(t *testing.T) {
	db := integrationPostgres(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	recipientID, _ := integrationCreateRecipient(t, ctx, db)
	generator := issue10BounceGenerator(t)
	verp, err := generator.AddressForRecipient(recipientID)
	if err != nil {
		t.Fatal(err)
	}

	_, err = NewRepository(db).ProcessDSN(ctx, generator, verp, issue10LegacyMalformedReport())
	if !errors.Is(err, dsn.ErrInvalidReport) {
		t.Fatalf("ProcessDSN() error = %v, want ErrInvalidReport", err)
	}

	var reports, events, suppressions int
	if err := db.QueryRow(ctx, `SELECT COUNT(*)::integer FROM processed_dsn_reports WHERE recipient_id = $1::uuid`, recipientID).Scan(&reports); err != nil {
		t.Fatalf("count processed reports: %v", err)
	}
	if err := db.QueryRow(ctx, `SELECT COUNT(*)::integer FROM delivery_status_events WHERE recipient_id = $1::uuid`, recipientID).Scan(&events); err != nil {
		t.Fatalf("count status events: %v", err)
	}
	if err := db.QueryRow(ctx, `SELECT COUNT(*)::integer FROM recipient_suppressions`).Scan(&suppressions); err != nil {
		t.Fatalf("count suppressions: %v", err)
	}
	var status string
	if err := db.QueryRow(ctx, `SELECT status FROM recipients WHERE id = $1::uuid`, recipientID).Scan(&status); err != nil {
		t.Fatalf("read recipient status: %v", err)
	}
	if reports != 0 || events != 0 || suppressions != 0 || status != "pending" {
		t.Fatalf("malformed report side effects: reports=%d events=%d suppressions=%d status=%q", reports, events, suppressions, status)
	}
}

func TestIntegrationProcessDSNDeduplicationIsScopedToRecipientID(t *testing.T) {
	db := integrationPostgres(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	firstRecipientID, _ := integrationCreateRecipient(t, ctx, db)
	secondRecipientID, _ := integrationCreateRecipient(t, ctx, db)
	generator := issue10BounceGenerator(t)
	secondVERP, err := generator.AddressForRecipient(secondRecipientID)
	if err != nil {
		t.Fatal(err)
	}
	rawReport := issue10LegacyMalformedReport()
	issue10SeedProcessedReport(t, ctx, db, firstRecipientID, rawReport)

	_, err = NewRepository(db).ProcessDSN(ctx, generator, secondVERP, rawReport)
	if !errors.Is(err, dsn.ErrInvalidReport) {
		t.Fatalf("ProcessDSN for different recipient = %v, want ErrInvalidReport rather than cross-recipient duplicate", err)
	}

	var secondRecipientReports int
	if err := db.QueryRow(ctx, `
        SELECT COUNT(*)::integer
        FROM processed_dsn_reports
        WHERE recipient_id = $1::uuid
    `, secondRecipientID).Scan(&secondRecipientReports); err != nil {
		t.Fatalf("count second recipient reports: %v", err)
	}
	if secondRecipientReports != 0 {
		t.Fatalf("second recipient processed report count = %d, want 0", secondRecipientReports)
	}
}

func TestIntegrationProcessDSNConcurrentFirstTimeRequestsAreIdempotent(t *testing.T) {
	db := integrationPostgres(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	recipientID, _ := integrationCreateRecipient(t, ctx, db)

	if _, err := db.Exec(ctx, `
    UPDATE recipients SET attempts = 1
    WHERE id = $1::uuid
`, recipientID); err != nil {
		t.Fatalf("seed recipient attempt: %v", err)
	}

	generator := issue10BounceGenerator(t)
	verp, err := generator.AddressForAttempt(recipientID, 1)
	if err != nil {
		t.Fatal(err)
	}
	rawReport := issue10ValidReport()
	repository := NewRepository(db)

	type outcome struct {
		result DSNProcessResult
		err    error
	}
	start := make(chan struct{})
	outcomes := make(chan outcome, 2)
	var workers sync.WaitGroup
	workers.Add(2)
	for i := 0; i < 2; i++ {
		go func() {
			defer workers.Done()
			<-start
			result, err := repository.ProcessDSN(ctx, generator, verp, rawReport)
			outcomes <- outcome{result: result, err: err}
		}()
	}
	close(start)

	duplicates := 0
	processed := 0
	for i := 0; i < 2; i++ {
		select {
		case got := <-outcomes:
			if got.err != nil {
				t.Fatalf("concurrent ProcessDSN() error: %v", got.err)
			}
			if got.result.Duplicate {
				duplicates++
			} else {
				processed++
			}
		case <-ctx.Done():
			t.Fatalf("timed out waiting for concurrent ProcessDSN calls: %v", ctx.Err())
		}
	}
	workers.Wait()
	if processed != 1 || duplicates != 1 {
		t.Fatalf("concurrent outcomes: processed=%d duplicates=%d, want 1 each", processed, duplicates)
	}

	var reports, events, suppressions int
	if err := db.QueryRow(ctx, `SELECT COUNT(*)::integer FROM processed_dsn_reports WHERE recipient_id = $1::uuid`, recipientID).Scan(&reports); err != nil {
		t.Fatalf("count processed reports: %v", err)
	}
	if err := db.QueryRow(ctx, `SELECT COUNT(*)::integer FROM delivery_status_events WHERE recipient_id = $1::uuid`, recipientID).Scan(&events); err != nil {
		t.Fatalf("count status events: %v", err)
	}
	if err := db.QueryRow(ctx, `SELECT COUNT(*)::integer FROM recipient_suppressions WHERE mailbox_key = 'recipient@example.test'`).Scan(&suppressions); err != nil {
		t.Fatalf("count suppressions: %v", err)
	}
	if reports != 1 || events != 1 || suppressions != 1 {
		t.Fatalf("concurrent persistence: reports=%d events=%d suppressions=%d, want 1 each", reports, events, suppressions)
	}
}

func issue10BounceGenerator(t *testing.T) *bounce.Generator {
	t.Helper()
	generator, err := bounce.NewGenerator("bounces.example.test", []byte(strings.Repeat("k", 32)))
	if err != nil {
		t.Fatalf("create issue 10 bounce generator: %v", err)
	}
	return generator
}

func issue10LegacyMalformedReport() []byte {
	return []byte("From: Mail Delivery Subsystem <mailer-daemon@example.net>\r\n" +
		"Message-ID: <dsn-issue-10-legacy@example.net>\r\n" +
		"MIME-Version: 1.0\r\n" +
		"Content-Type: multipart/report; report-type=delivery-status; boundary=dsn-issue-10\r\n\r\n" +
		"--dsn-issue-10\r\nContent-Type: text/plain; charset=utf-8\r\n\r\nDelivery failed.\r\n" +
		"--dsn-issue-10\r\nContent-Type: message/delivery-status\r\n\r\n" +
		"Reporting-MTA: dns; mx.example.net\r\n" +
		"Remote-MTA: dns; mx1.example.net\r\n" +
		"Remote-MTA: dns; mx2.example.net\r\n\r\n" +
		"Final-Recipient: rfc822; recipient@example.test\r\n" +
		"Action: failed\r\nStatus: 5.1.1\r\n" +
		"Diagnostic-Code: smtp; 550 5.1.1 user unknown\r\n\r\n" +
		"--dsn-issue-10--\r\n")
}

func issue10ValidReport() []byte {
	return []byte("From: Mail Delivery Subsystem <mailer-daemon@example.net>\r\n" +
		"Message-ID: <dsn-issue-10-valid@example.net>\r\n" +
		"MIME-Version: 1.0\r\n" +
		"Content-Type: multipart/report; report-type=delivery-status; boundary=dsn-issue-10-valid\r\n\r\n" +
		"--dsn-issue-10-valid\r\nContent-Type: text/plain; charset=utf-8\r\n\r\nDelivery failed.\r\n" +
		"--dsn-issue-10-valid\r\nContent-Type: message/delivery-status\r\n\r\n" +
		"Reporting-MTA: dns; mx.example.net\r\n\r\n" +
		"Final-Recipient: rfc822; recipient@example.test\r\n" +
		"Action: failed\r\nStatus: 5.1.1\r\n" +
		"Diagnostic-Code: smtp; 550 5.1.1 user unknown\r\n\r\n" +
		"--dsn-issue-10-valid--\r\n")
}

func issue10SeedProcessedReport(t *testing.T, ctx context.Context, db *pgxpool.Pool, recipientID string, rawReport []byte) string {
	t.Helper()
	hash := sha256.Sum256(rawReport)
	hashHex := hex.EncodeToString(hash[:])
	var reportID string
	err := db.QueryRow(ctx, `
        INSERT INTO processed_dsn_reports (
            recipient_id, report_sha256, message_id, final_recipient,
            action, enhanced_status_code, diagnostic, reporting_mta
        )
        VALUES ($1::uuid, $2, '<dsn-issue-10-legacy@example.net>', 'recipient@example.test',
                'failed', '5.1.1', 'legacy diagnostic', 'dns; mx.example.net')
        RETURNING id::text
    `, recipientID, hashHex).Scan(&reportID)
	if err != nil {
		t.Fatalf("seed existing processed DSN report: %v", err)
	}
	return reportID
}
