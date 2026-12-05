package delivery

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5/pgxpool"

	"mailforge/internal/bounce"
)

func TestShouldApplyFailedDSN(t *testing.T) {
	tests := []struct {
		name                   string
		status                 string
		finalDeliveryConfirmed bool
		operatorReconciled     bool
		want                   bool
	}{
		{name: "pending can become bounced", status: "pending", want: true},
		{name: "in-flight can become bounced", status: "delivering", want: true},
		{name: "deferred can become bounced", status: "deferred", want: true},
		{name: "next-hop acceptance can become bounced", status: "delivered", want: true},
		{name: "unreconciled unknown can become bounced", status: "unknown", want: true},
		{name: "final delivery confirmation is preserved", status: "delivered", finalDeliveryConfirmed: true, want: false},
		{name: "operator reconciliation is preserved", status: "delivered", operatorReconciled: true, want: false},
		{name: "accepted operator reconciliation is preserved", status: "deferred", operatorReconciled: true, want: false},
		{name: "bounced remains bounced", status: "bounced", want: false},
		{name: "suppressed remains suppressed", status: "suppressed", want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := shouldApplyFailedDSN(tt.status, tt.finalDeliveryConfirmed, tt.operatorReconciled)
			if got != tt.want {
				t.Fatalf("shouldApplyFailedDSN(%q, final=%t, reconciled=%t) = %t, want %t",
					tt.status, tt.finalDeliveryConfirmed, tt.operatorReconciled, got, tt.want)
			}
		})
	}
}

func TestIntegrationFailedDSNAfterNextHopAcceptanceBouncesRecipient(t *testing.T) {
	db := integrationPostgres(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	recipientID, _ := integrationCreateRecipient(t, ctx, db)
	if _, err := db.Exec(ctx, `
		UPDATE recipients
		SET status = 'delivered',
			delivered_at = NOW(),
			last_smtp_code = 250,
			attempts = 1
		WHERE id = $1::uuid
	`, recipientID); err != nil {
		t.Fatalf("seed next-hop accepted recipient: %v", err)
	}

	generator, verp := newTestVERP(t, recipientID)
	repository := NewRepository(db)
	result, err := repository.ProcessDSN(ctx, generator, verp, failedHardBounceDSNReport())
	if err != nil {
		t.Fatalf("ProcessDSN(): %v", err)
	}
	if result.Duplicate || result.Action != "failed" || !result.Suppressed {
		t.Fatalf("ProcessDSN() result = %#v, want newly processed failed hard-bounce", result)
	}

	assertRecipientDeliveryState(t, ctx, db, recipientID, "bounced", true, false)
	assertLatestDSNStatusEvent(t, ctx, db, recipientID, "delivered", "bounced")

	// A byte-identical retry remains a no-op after the transition.
	duplicate, err := repository.ProcessDSN(ctx, generator, verp, failedHardBounceDSNReport())
	if err != nil {
		t.Fatalf("ProcessDSN() duplicate: %v", err)
	}
	if !duplicate.Duplicate {
		t.Fatalf("duplicate result = %#v, want Duplicate=true", duplicate)
	}
	var reports, events, suppressions int
	if err := db.QueryRow(ctx, `SELECT COUNT(*)::integer FROM processed_dsn_reports WHERE recipient_id = $1::uuid`, recipientID).Scan(&reports); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(ctx, `SELECT COUNT(*)::integer FROM delivery_status_events WHERE recipient_id = $1::uuid`, recipientID).Scan(&events); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(ctx, `SELECT COUNT(*)::integer FROM recipient_suppressions WHERE mailbox_key = 'recipient@example.test'`).Scan(&suppressions); err != nil {
		t.Fatal(err)
	}
	if reports != 1 || events != 1 || suppressions != 1 {
		t.Fatalf("duplicate side effects: reports=%d events=%d suppressions=%d, want 1 each", reports, events, suppressions)
	}
}

func TestIntegrationFailedDSNAfterFinalDeliveryConfirmationPreservesDelivered(t *testing.T) {
	db := integrationPostgres(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	recipientID, _ := integrationCreateRecipient(t, ctx, db)
	if _, err := db.Exec(ctx, `
		UPDATE recipients
		SET status = 'delivered',
			delivered_at = NOW(),
			final_delivery_confirmed_at = NOW(),
			attempts = 1
		WHERE id = $1::uuid
	`, recipientID); err != nil {
		t.Fatalf("seed final delivery confirmation: %v", err)
	}

	generator, verp := newTestVERP(t, recipientID)
	result, err := NewRepository(db).ProcessDSN(ctx, generator, verp, failedHardBounceDSNReport())
	if err != nil {
		t.Fatalf("ProcessDSN(): %v", err)
	}
	if result.Duplicate || result.Suppressed {
		t.Fatalf("ProcessDSN() result = %#v, want report recorded without applying a contradictory hard-bounce suppression", result)
	}

	var suppressions int
	if err := db.QueryRow(ctx, `SELECT COUNT(*)::integer FROM recipient_suppressions WHERE mailbox_key = 'recipient@example.test'`).Scan(&suppressions); err != nil {
		t.Fatal(err)
	}
	if suppressions != 0 {
		t.Fatalf("suppression rows = %d, want 0 after final delivery confirmation", suppressions)
	}

	assertRecipientDeliveryState(t, ctx, db, recipientID, "delivered", false, true)
	assertLatestDSNStatusEvent(t, ctx, db, recipientID, "delivered", "delivered")
}

func TestIntegrationLateFailedDSNAfterOperatorReconciliationPreservesDecision(t *testing.T) {
	db := integrationPostgres(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	recipientID, _ := integrationCreateRecipient(t, ctx, db)
	if _, err := db.Exec(ctx, `
		UPDATE recipients
		SET status = 'unknown', unknown_at = NOW(), attempts = 1
		WHERE id = $1::uuid
	`, recipientID); err != nil {
		t.Fatalf("seed ambiguous recipient: %v", err)
	}

	repository := NewRepository(db)
	if err := repository.ReconcileUnknownRecipient(ctx, UnknownReconciliation{
		RecipientID: recipientID,
		Decision:    "accepted",
		Actor:       "oncall@example.test",
		Reason:      "Remote MTA logs confirm next-hop acceptance",
		Evidence:    "INC-ISSUE-4 / relay acceptance log",
	}); err != nil {
		t.Fatalf("reconcile ambiguous recipient: %v", err)
	}

	generator, verp := newTestVERP(t, recipientID)
	result, err := repository.ProcessDSN(ctx, generator, verp, failedHardBounceDSNReport())
	if err != nil {
		t.Fatalf("ProcessDSN() after operator reconciliation: %v", err)
	}
	if result.Duplicate || !result.Suppressed {
		t.Fatalf("ProcessDSN() result = %#v, want new DSN plus independent suppression", result)
	}

	assertRecipientDeliveryState(t, ctx, db, recipientID, "delivered", false, false)
	assertLatestDSNStatusEvent(t, ctx, db, recipientID, "delivered", "delivered")
	var auditRows int
	if err := db.QueryRow(ctx, `SELECT COUNT(*)::integer FROM delivery_reconciliations WHERE recipient_id = $1::uuid`, recipientID).Scan(&auditRows); err != nil {
		t.Fatal(err)
	}
	if auditRows != 1 {
		t.Fatalf("reconciliation audit rows = %d, want 1", auditRows)
	}
}

func TestIntegrationDeliveredDSNResolvesAndStopsRetry(t *testing.T) {
	db := integrationPostgres(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	repository := NewRepository(db)
	for _, initialStatus := range []string{"deferred", "unknown"} {
		t.Run(initialStatus, func(t *testing.T) {
			recipientID, _ := integrationCreateRecipient(t, ctx, db)
			if _, err := db.Exec(ctx, `
				UPDATE recipients
				SET status = $2,
				    attempts = 1,
				    next_attempt_at = CASE WHEN $2 = 'deferred' THEN NOW() ELSE NULL END,
				    unknown_at = CASE WHEN $2 = 'unknown' THEN NOW() ELSE NULL END
				WHERE id = $1::uuid
			`, recipientID, initialStatus); err != nil {
				t.Fatalf("seed %s recipient: %v", initialStatus, err)
			}

			generator, verp := newTestVERPForAttempt(t, recipientID, 1)
			result, err := repository.ProcessDSN(ctx, generator, verp, deliveredDSNReport())
			if err != nil {
				t.Fatalf("ProcessDSN(): %v", err)
			}
			if result.Duplicate || result.Action != "delivered" {
				t.Fatalf("ProcessDSN() result = %#v, want a newly processed delivered report", result)
			}

			var status string
			var deliveredAt, finalConfirmed, nextAttemptCleared, leaseCleared bool
			if err := db.QueryRow(ctx, `
				SELECT status,
				       delivered_at IS NOT NULL,
				       final_delivery_confirmed_at IS NOT NULL,
				       next_attempt_at IS NULL,
				       delivery_lease_until IS NULL AND delivery_lease_token IS NULL
				FROM recipients
				WHERE id = $1::uuid
			`, recipientID).Scan(
				&status, &deliveredAt, &finalConfirmed, &nextAttemptCleared, &leaseCleared,
			); err != nil {
				t.Fatal(err)
			}
			if status != "delivered" || !deliveredAt || !finalConfirmed || !nextAttemptCleared || !leaseCleared {
				t.Fatalf("state = status:%q delivered_at:%t final_confirmed:%t next_attempt_cleared:%t lease_cleared:%t",
					status, deliveredAt, finalConfirmed, nextAttemptCleared, leaseCleared)
			}

			var fromStatus, toStatus, eventType string
			if err := db.QueryRow(ctx, `
				SELECT from_status, to_status, event_type
				FROM delivery_status_events
				WHERE recipient_id = $1::uuid
				ORDER BY created_at DESC, id DESC
				LIMIT 1
			`, recipientID).Scan(&fromStatus, &toStatus, &eventType); err != nil {
				t.Fatal(err)
			}
			if fromStatus != initialStatus || toStatus != "delivered" || eventType != "dsn_delivered" {
				t.Fatalf("event = %q -> %q (%s), want %q -> delivered (dsn_delivered)",
					fromStatus, toStatus, eventType, initialStatus)
			}

			claimed, err := repository.ClaimRecipient(ctx, recipientID)
			if err != nil {
				t.Fatalf("ClaimRecipient() after final delivery confirmation: %v", err)
			}
			if claimed != nil {
				t.Fatalf("ClaimRecipient() returned %#v after final delivery confirmation", claimed)
			}
		})
	}
}

func TestIntegrationLateFailedDSNDoesNotCancelAuthorizedRetry(t *testing.T) {
	db := integrationPostgres(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	recipientID, _ := integrationCreateRecipient(t, ctx, db)
	if _, err := db.Exec(ctx, `
		UPDATE recipients
		SET status = 'unknown', unknown_at = NOW(), attempts = 1
		WHERE id = $1::uuid
	`, recipientID); err != nil {
		t.Fatalf("seed ambiguous recipient: %v", err)
	}

	repository := NewRepository(db)
	if err := repository.ReconcileUnknownRecipient(ctx, UnknownReconciliation{
		RecipientID: recipientID,
		Decision:    "retry",
		Actor:       "oncall@example.test",
		Reason:      "Verified remote MTA did not accept the message",
		Evidence:    "INC-ISSUE-4 / relay logs",
	}); err != nil {
		t.Fatalf("reconcile retry: %v", err)
	}

	generator, verp := newTestVERPForAttempt(t, recipientID, 1)
	result, err := repository.ProcessDSN(ctx, generator, verp, failedHardBounceDSNReport())
	if err != nil {
		t.Fatalf("ProcessDSN() after retry reconciliation: %v", err)
	}
	if result.Duplicate || result.Suppressed {
		t.Fatalf("ProcessDSN() result = %#v, want history-only report that preserves the authorized retry", result)
	}

	var status string
	var retryStillScheduled bool
	if err := db.QueryRow(ctx, `
		SELECT status, next_attempt_at IS NOT NULL
		FROM recipients
		WHERE id = $1::uuid
	`, recipientID).Scan(&status, &retryStillScheduled); err != nil {
		t.Fatal(err)
	}
	if status != "deferred" || !retryStillScheduled {
		t.Fatalf("recipient state = %q retry_scheduled=%t; want deferred/true", status, retryStillScheduled)
	}

	var suppressions, retryEvents int
	if err := db.QueryRow(ctx, `
		SELECT COUNT(*)::integer
		FROM recipient_suppressions
		WHERE mailbox_key = 'recipient@example.test'
	`).Scan(&suppressions); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(ctx, `
		SELECT COUNT(*)::integer
		FROM outbox_events
		WHERE aggregate_id = $1::uuid
		  AND event_type = 'recipient.delivery_requested'
		  AND idempotency_key = 'recipient.delivery_requested:' || $1::text || ':2'
	`, recipientID).Scan(&retryEvents); err != nil {
		t.Fatal(err)
	}
	if suppressions != 0 || retryEvents != 1 {
		t.Fatalf("suppression rows=%d retry events=%d; want 0/1", suppressions, retryEvents)
	}

	assertLatestDSNStatusEvent(t, ctx, db, recipientID, "deferred", "deferred")
}

func TestIntegrationPreservedDSNDiagnosticRemainsValidUTF8(t *testing.T) {
	db := integrationPostgres(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	recipientID, _ := integrationCreateRecipient(t, ctx, db)
	if _, err := db.Exec(ctx, `
		UPDATE recipients
		SET status = 'unknown', unknown_at = NOW(), attempts = 1
		WHERE id = $1::uuid
	`, recipientID); err != nil {
		t.Fatal(err)
	}

	repository := NewRepository(db)
	if err := repository.ReconcileUnknownRecipient(ctx, UnknownReconciliation{
		RecipientID: recipientID,
		Decision:    "accepted",
		Actor:       "oncall@example.test",
		Reason:      "Remote MTA logs confirm next-hop acceptance",
		Evidence:    "INC-ISSUE-4 / relay acceptance log",
	}); err != nil {
		t.Fatalf("reconcile accepted: %v", err)
	}

	diagnostic := strings.Repeat("€", 650) // 1950 bytes, below the parser's 2000-byte limit.
	rawReport := strings.Replace(
		string(failedHardBounceDSNReport()),
		"550 5.1.1 user unknown",
		diagnostic,
		1,
	)
	generator, verp := newTestVERPForAttempt(t, recipientID, 1)
	if _, err := repository.ProcessDSN(ctx, generator, verp, []byte(rawReport)); err != nil {
		t.Fatalf("ProcessDSN() with multibyte diagnostic: %v", err)
	}

	var eventDiagnostic string
	if err := db.QueryRow(ctx, `
		SELECT diagnostic
		FROM delivery_status_events
		WHERE recipient_id = $1::uuid
		ORDER BY created_at DESC, id DESC
		LIMIT 1
	`, recipientID).Scan(&eventDiagnostic); err != nil {
		t.Fatal(err)
	}
	if !utf8.ValidString(eventDiagnostic) {
		t.Fatalf("stored diagnostic is not valid UTF-8")
	}
	if len(eventDiagnostic) > 2000 {
		t.Fatalf("diagnostic is %d bytes, want <= 2000", len(eventDiagnostic))
	}
	if !strings.Contains(eventDiagnostic, "state preserved by transition policy") {
		t.Fatalf("diagnostic note was lost: %q", eventDiagnostic)
	}
}

func TestIntegrationFailedDSNResolvesUnreconciledUnknownRecipient(t *testing.T) {
	db := integrationPostgres(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	recipientID, _ := integrationCreateRecipient(t, ctx, db)
	if _, err := db.Exec(ctx, `
		UPDATE recipients
		SET status = 'unknown',
			unknown_at = NOW(),
			attempts = 1
		WHERE id = $1::uuid
	`, recipientID); err != nil {
		t.Fatalf("seed unreconciled unknown recipient: %v", err)
	}

	generator, verp := newTestVERP(t, recipientID)
	if _, err := NewRepository(db).ProcessDSN(ctx, generator, verp, failedHardBounceDSNReport()); err != nil {
		t.Fatalf("ProcessDSN(): %v", err)
	}
	assertRecipientDeliveryState(t, ctx, db, recipientID, "bounced", true, false)
	assertLatestDSNStatusEvent(t, ctx, db, recipientID, "unknown", "bounced")
}

func TestIntegrationFailedDSNDoesNotOverwriteSuppressedRecipient(t *testing.T) {
	db := integrationPostgres(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	recipientID, _ := integrationCreateRecipient(t, ctx, db)
	if _, err := db.Exec(ctx, `UPDATE recipients
		SET status = 'suppressed',
			attempts = 1
		WHERE id = $1::uuid`, recipientID); err != nil {
		t.Fatalf("seed suppressed recipient: %v", err)
	}

	generator, verp := newTestVERP(t, recipientID)
	if _, err := NewRepository(db).ProcessDSN(ctx, generator, verp, failedHardBounceDSNReport()); err != nil {
		t.Fatalf("ProcessDSN(): %v", err)
	}
	assertRecipientDeliveryState(t, ctx, db, recipientID, "suppressed", false, false)
	assertLatestDSNStatusEvent(t, ctx, db, recipientID, "suppressed", "suppressed")
}

func newTestVERP(t *testing.T, recipientID string) (*bounce.Generator, string) {
	return newTestVERPForAttempt(t, recipientID, 1)
}

func newTestVERPForAttempt(
	t *testing.T,
	recipientID string,
	attempt int,
) (*bounce.Generator, string) {
	t.Helper()

	generator, err := bounce.NewGenerator(
		"bounces.example.test",
		[]byte(strings.Repeat("i", 32)),
	)
	if err != nil {
		t.Fatalf("create bounce generator: %v", err)
	}

	verp, err := generator.AddressForAttempt(recipientID, attempt)
	if err != nil {
		t.Fatalf("create VERP address: %v", err)
	}

	return generator, verp
}

func failedHardBounceDSNReport() []byte {
	return []byte("From: Mail Delivery Subsystem <mailer-daemon@example.net>\r\n" +
		"Message-ID: <dsn-issue-4-failed@example.net>\r\n" +
		"MIME-Version: 1.0\r\n" +
		"Content-Type: multipart/report; report-type=delivery-status; boundary=dsn-issue-4\r\n\r\n" +
		"--dsn-issue-4\r\nContent-Type: text/plain; charset=utf-8\r\n\r\nDelivery failed.\r\n" +
		"--dsn-issue-4\r\nContent-Type: message/delivery-status\r\n\r\n" +
		"Reporting-MTA: dns; mx.example.net\r\n\r\n" +
		"Final-Recipient: rfc822; recipient@example.test\r\n" +
		"Action: failed\r\nStatus: 5.1.1\r\n" +
		"Diagnostic-Code: smtp; 550 5.1.1 user unknown\r\n\r\n" +
		"--dsn-issue-4--\r\n")
}

func deliveredDSNReport() []byte {
	return []byte(
		"From: Mail Delivery Subsystem <mailer-daemon@example.net>\r\n" +
			"Message-ID: <dsn-issue-4-delivered@example.net>\r\n" +
			"MIME-Version: 1.0\r\n" +
			"Content-Type: multipart/report; report-type=delivery-status; boundary=dsn-issue-4-delivered\r\n\r\n" +
			"--dsn-issue-4-delivered\r\nContent-Type: text/plain; charset=utf-8\r\n\r\nDelivery confirmed.\r\n" +
			"--dsn-issue-4-delivered\r\nContent-Type: message/delivery-status\r\n\r\n" +
			"Reporting-MTA: dns; mx.example.net\r\n\r\n" +
			"Final-Recipient: rfc822; recipient@example.test\r\n" +
			"Action: delivered\r\nStatus: 2.0.0\r\n\r\n" +
			"--dsn-issue-4-delivered--\r\n",
	)
}

func assertRecipientDeliveryState(
	t *testing.T,
	ctx context.Context,
	db *pgxpool.Pool,
	recipientID string,
	wantStatus string,
	wantBouncedAt bool,
	wantFinalConfirmation bool,
) {
	t.Helper()
	var status string
	var bouncedAt, finalConfirmed bool
	if err := db.QueryRow(ctx, `
		SELECT status, bounced_at IS NOT NULL, final_delivery_confirmed_at IS NOT NULL
		FROM recipients WHERE id = $1::uuid
	`, recipientID).Scan(&status, &bouncedAt, &finalConfirmed); err != nil {
		t.Fatalf("read recipient state: %v", err)
	}
	if status != wantStatus || bouncedAt != wantBouncedAt || finalConfirmed != wantFinalConfirmation {
		t.Fatalf("recipient state = status:%q bounced_at:%t final_confirmed:%t; want %q/%t/%t",
			status, bouncedAt, finalConfirmed, wantStatus, wantBouncedAt, wantFinalConfirmation)
	}
}

func assertLatestDSNStatusEvent(t *testing.T, ctx context.Context, db *pgxpool.Pool, recipientID, wantFrom, wantTo string) {
	t.Helper()
	var fromStatus, toStatus, eventType, diagnostic string
	if err := db.QueryRow(ctx, `
		SELECT from_status, to_status, event_type, COALESCE(diagnostic, '')
		FROM delivery_status_events
		WHERE recipient_id = $1::uuid
		ORDER BY created_at DESC, id DESC
		LIMIT 1
	`, recipientID).Scan(&fromStatus, &toStatus, &eventType, &diagnostic); err != nil {
		t.Fatalf("read latest recipient event: %v", err)
	}
	if fromStatus != wantFrom || toStatus != wantTo || eventType != "dsn_failed" {
		t.Fatalf("latest event = %q -> %q (%s), want %q -> %q (dsn_failed)",
			fromStatus, toStatus, eventType, wantFrom, wantTo)
	}
	if wantFrom == wantTo && !strings.Contains(diagnostic, "state preserved by transition policy") {
		t.Fatalf("preserved-state event diagnostic = %q, want preservation explanation", diagnostic)
	}
}

func TestIntegrationStaleFailedDSNDoesNotOverwriteNewerAttempt(t *testing.T) {
	db := integrationPostgres(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	recipientID, _ := integrationCreateRecipient(t, ctx, db)
	if _, err := db.Exec(ctx, `
		UPDATE recipients
		SET status = 'delivered', delivered_at = NOW(), attempts = 2
		WHERE id = $1::uuid
	`, recipientID); err != nil {
		t.Fatal(err)
	}

	generator, verp := newTestVERPForAttempt(t, recipientID, 1)
	result, err := NewRepository(db).ProcessDSN(
		ctx, generator, verp, failedHardBounceDSNReport(),
	)
	if err != nil {
		t.Fatalf("ProcessDSN(): %v", err)
	}
	if result.Duplicate || result.Suppressed {
		t.Fatalf("result = %#v, want history-only stale report", result)
	}

	var storedAttempt int
	err = db.QueryRow(ctx, `
    SELECT attempt_number
    FROM processed_dsn_reports
    WHERE recipient_id = $1::uuid
`, recipientID).Scan(&storedAttempt)
	if err != nil {
		t.Fatal(err)
	}

	if storedAttempt != 1 {
		t.Fatalf("stored DSN attempt = %d, want 1", storedAttempt)
	}

	assertRecipientDeliveryState(t, ctx, db, recipientID, "delivered", false, false)
	assertLatestDSNStatusEvent(t, ctx, db, recipientID, "delivered", "delivered")

	var suppressions int
	if err := db.QueryRow(ctx, `
		SELECT COUNT(*)::integer
		FROM recipient_suppressions
		WHERE mailbox_key = 'recipient@example.test'
	`).Scan(&suppressions); err != nil {
		t.Fatal(err)
	}
	if suppressions != 0 {
		t.Fatalf("suppressions = %d, want 0", suppressions)
	}
}

func TestIntegrationStaleDeliveredDSNDoesNotConfirmNewerAttempt(t *testing.T) {
	db := integrationPostgres(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	recipientID, _ := integrationCreateRecipient(t, ctx, db)
	if _, err := db.Exec(ctx, `
		UPDATE recipients
		SET status = 'delivered', delivered_at = NOW(), attempts = 2
		WHERE id = $1::uuid
	`, recipientID); err != nil {
		t.Fatal(err)
	}

	generator, verp := newTestVERPForAttempt(t, recipientID, 1)
	result, err := NewRepository(db).ProcessDSN(
		ctx, generator, verp, deliveredDSNReport(),
	)
	if err != nil {
		t.Fatalf("ProcessDSN(): %v", err)
	}
	if result.Duplicate || result.Action != "delivered" {
		t.Fatalf("result = %#v, want newly recorded delivered report", result)
	}

	var storedAttempt int
	err = db.QueryRow(ctx, `
    SELECT attempt_number
    FROM processed_dsn_reports
    WHERE recipient_id = $1::uuid
`, recipientID).Scan(&storedAttempt)
	if err != nil {
		t.Fatal(err)
	}

	if storedAttempt != 1 {
		t.Fatalf("stored DSN attempt = %d, want 1", storedAttempt)
	}

	var status string
	var finalConfirmed bool
	if err := db.QueryRow(ctx, `
		SELECT status, final_delivery_confirmed_at IS NOT NULL
		FROM recipients
		WHERE id = $1::uuid
	`, recipientID).Scan(&status, &finalConfirmed); err != nil {
		t.Fatal(err)
	}
	if status != "delivered" || finalConfirmed {
		t.Fatalf("recipient status=%q final_confirmed=%t; want delivered/false",
			status, finalConfirmed)
	}
}

func TestIntegrationRetryReconciliationDoesNotBlockNewAttemptDSN(t *testing.T) {
	db := integrationPostgres(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	recipientID, _ := integrationCreateRecipient(t, ctx, db)
	if _, err := db.Exec(ctx, `
		UPDATE recipients
		SET status = 'unknown', unknown_at = NOW(), attempts = 1
		WHERE id = $1::uuid
	`, recipientID); err != nil {
		t.Fatal(err)
	}

	repository := NewRepository(db)
	if err := repository.ReconcileUnknownRecipient(ctx, UnknownReconciliation{
		RecipientID: recipientID,
		Decision:    "retry",
		Actor:       "oncall@example.test",
		Reason:      "Verified remote MTA did not accept the message",
		Evidence:    "INC-ISSUE-4 / relay logs",
	}); err != nil {
		t.Fatalf("reconcile retry: %v", err)
	}

	// Simulate attempt 2 being claimed and accepted by the next-hop relay.
	if _, err := db.Exec(ctx, `
		UPDATE recipients
		SET status = 'delivered', delivered_at = NOW(), attempts = 2
		WHERE id = $1::uuid
	`, recipientID); err != nil {
		t.Fatal(err)
	}

	generator, verp := newTestVERPForAttempt(t, recipientID, 2)
	result, err := repository.ProcessDSN(
		ctx, generator, verp, failedHardBounceDSNReport(),
	)
	if err != nil {
		t.Fatalf("ProcessDSN for attempt 2: %v", err)
	}
	if result.Duplicate || !result.Suppressed {
		t.Fatalf("result = %#v, want attempt-2 hard bounce", result)
	}

	assertRecipientDeliveryState(t, ctx, db, recipientID, "bounced", true, false)

	var reconciliationAttempt int
	var decision string
	if err := db.QueryRow(ctx, `
		SELECT attempt_number, decision
		FROM delivery_reconciliations
		WHERE recipient_id = $1::uuid
	`, recipientID).Scan(&reconciliationAttempt, &decision); err != nil {
		t.Fatal(err)
	}
	if reconciliationAttempt != 1 || decision != "retry" {
		t.Fatalf("reconciliation = attempt %d, decision %q; want attempt 1, retry",
			reconciliationAttempt, decision)
	}
}

func TestIntegrationFutureDSNAttemptIsRejected(t *testing.T) {
	db := integrationPostgres(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	recipientID, _ := integrationCreateRecipient(t, ctx, db)
	if _, err := db.Exec(ctx, `
		UPDATE recipients SET attempts = 1
		WHERE id = $1::uuid
	`, recipientID); err != nil {
		t.Fatal(err)
	}

	generator, verp := newTestVERPForAttempt(t, recipientID, 2)
	_, err := NewRepository(db).ProcessDSN(
		ctx, generator, verp, failedHardBounceDSNReport(),
	)
	if !errors.Is(err, ErrDSNAttemptMismatch) {
		t.Fatalf("ProcessDSN error = %v, want ErrDSNAttemptMismatch", err)
	}

	var reports, events int
	if err := db.QueryRow(ctx, `
		SELECT COUNT(*)::integer
		FROM processed_dsn_reports
		WHERE recipient_id = $1::uuid
	`, recipientID).Scan(&reports); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(ctx, `
		SELECT COUNT(*)::integer
		FROM delivery_status_events
		WHERE recipient_id = $1::uuid
	`, recipientID).Scan(&events); err != nil {
		t.Fatal(err)
	}
	if reports != 0 || events != 0 {
		t.Fatalf("future DSN side effects: reports=%d events=%d, want 0 each",
			reports, events)
	}
}

func TestIntegrationLegacyVERPIsHistoryOnly(t *testing.T) {
	db := integrationPostgres(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	recipientID, _ := integrationCreateRecipient(t, ctx, db)

	generator, err := bounce.NewGenerator(
		"bounces.example.test",
		[]byte(strings.Repeat("i", 32)),
	)
	if err != nil {
		t.Fatal(err)
	}

	verp, err := generator.AddressForRecipient(recipientID)
	if err != nil {
		t.Fatal(err)
	}

	result, err := NewRepository(db).ProcessDSN(
		ctx, generator, verp, failedHardBounceDSNReport(),
	)
	if err != nil {
		t.Fatalf("ProcessDSN(): %v", err)
	}

	if result.Duplicate || result.Suppressed {
		t.Fatalf("result = %#v, want history-only legacy report", result)
	}

	assertRecipientDeliveryState(
		t, ctx, db, recipientID, "pending", false, false,
	)

	var storedAttempt int
	err = db.QueryRow(ctx, `
		SELECT attempt_number
		FROM processed_dsn_reports
		WHERE recipient_id = $1::uuid
	`, recipientID).Scan(&storedAttempt)
	if err != nil {
		t.Fatal(err)
	}
	if storedAttempt != 0 {
		t.Fatalf("stored attempt = %d, want 0 for legacy VERP", storedAttempt)
	}
}

func TestIntegrationSameDSNBodyCanBeProcessedAcrossAttempts(t *testing.T) {
	db := integrationPostgres(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	recipientID, _ := integrationCreateRecipient(t, ctx, db)

	if _, err := db.Exec(ctx, `
        UPDATE recipients
        SET status = 'delivered', delivered_at = NOW(), attempts = 1
        WHERE id = $1::uuid
    `, recipientID); err != nil {
		t.Fatal(err)
	}

	repository := NewRepository(db)
	report := delayedDSNReport()

	generator1, verp1 := newTestVERPForAttempt(t, recipientID, 1)
	first, err := repository.ProcessDSN(ctx, generator1, verp1, report)
	if err != nil {
		t.Fatalf("process attempt-1 DSN: %v", err)
	}
	if first.Duplicate {
		t.Fatal("first report unexpectedly marked duplicate")
	}

	if _, err := db.Exec(ctx, `
        UPDATE recipients
        SET status = 'delivered', attempts = 2
        WHERE id = $1::uuid
    `, recipientID); err != nil {
		t.Fatal(err)
	}

	generator2, verp2 := newTestVERPForAttempt(t, recipientID, 2)
	second, err := repository.ProcessDSN(ctx, generator2, verp2, report)
	if err != nil {
		t.Fatalf("process attempt-2 DSN: %v", err)
	}
	if second.Duplicate {
		t.Fatal("same report body for a different attempt was marked duplicate")
	}

	var reports, distinctAttempts, minAttempt, maxAttempt int
	err = db.QueryRow(ctx, `
        SELECT
            COUNT(*)::integer,
            COUNT(DISTINCT attempt_number)::integer,
            MIN(attempt_number),
            MAX(attempt_number)
        FROM processed_dsn_reports
        WHERE recipient_id = $1::uuid
    `, recipientID).Scan(
		&reports, &distinctAttempts, &minAttempt, &maxAttempt,
	)
	if err != nil {
		t.Fatal(err)
	}

	if reports != 2 || distinctAttempts != 2 || minAttempt != 1 || maxAttempt != 2 {
		t.Fatalf(
			"reports=%d distinct attempts=%d range=%d-%d; want 2, 2, 1-2",
			reports, distinctAttempts, minAttempt, maxAttempt,
		)
	}
}

func delayedDSNReport() []byte {
	return []byte(
		"From: Mail Delivery Subsystem <mailer-daemon@example.net>\r\n" +
			"Message-ID: <dsn-delayed@example.net>\r\n" +
			"MIME-Version: 1.0\r\n" +
			"Content-Type: multipart/report; report-type=delivery-status; boundary=dsn-delayed\r\n\r\n" +
			"--dsn-delayed\r\nContent-Type: text/plain; charset=utf-8\r\n\r\nDelivery delayed.\r\n" +
			"--dsn-delayed\r\nContent-Type: message/delivery-status\r\n\r\n" +
			"Reporting-MTA: dns; mx.example.net\r\n\r\n" +
			"Final-Recipient: rfc822; recipient@example.test\r\n" +
			"Action: delayed\r\nStatus: 4.0.0\r\n" +
			"Diagnostic-Code: smtp; 451 4.0.0 temporary failure\r\n\r\n" +
			"--dsn-delayed--\r\n",
	)
}
