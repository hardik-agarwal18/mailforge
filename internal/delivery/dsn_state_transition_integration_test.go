package delivery

import (
	"context"
	"strings"
	"testing"
	"time"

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
		{name: "reconciled retry is preserved", status: "deferred", operatorReconciled: true, want: false},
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
		SET status = 'delivered', delivered_at = NOW(), last_smtp_code = 250
		WHERE id = $1::uuid
	`, recipientID); err != nil {
		t.Fatalf("seed next-hop accepted recipient: %v", err)
	}

	generator, verp := issue4VERP(t, recipientID)
	repository := NewRepository(db)
	result, err := repository.ProcessDSN(ctx, generator, verp, issue4FailedReport())
	if err != nil {
		t.Fatalf("ProcessDSN(): %v", err)
	}
	if result.Duplicate || result.Action != "failed" || !result.Suppressed {
		t.Fatalf("ProcessDSN() result = %#v, want newly processed failed hard-bounce", result)
	}

	assertIssue4RecipientState(t, ctx, db, recipientID, "bounced", true, false)
	assertIssue4LastEvent(t, ctx, db, recipientID, "delivered", "bounced")

	// A byte-identical retry remains a no-op after the transition.
	duplicate, err := repository.ProcessDSN(ctx, generator, verp, issue4FailedReport())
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
		SET status = 'delivered', delivered_at = NOW(), final_delivery_confirmed_at = NOW()
		WHERE id = $1::uuid
	`, recipientID); err != nil {
		t.Fatalf("seed final delivery confirmation: %v", err)
	}

	generator, verp := issue4VERP(t, recipientID)
	result, err := NewRepository(db).ProcessDSN(ctx, generator, verp, issue4FailedReport())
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

	assertIssue4RecipientState(t, ctx, db, recipientID, "delivered", false, true)
	assertIssue4LastEvent(t, ctx, db, recipientID, "delivered", "delivered")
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

	generator, verp := issue4VERP(t, recipientID)
	result, err := repository.ProcessDSN(ctx, generator, verp, issue4FailedReport())
	if err != nil {
		t.Fatalf("ProcessDSN() after operator reconciliation: %v", err)
	}
	if result.Duplicate || !result.Suppressed {
		t.Fatalf("ProcessDSN() result = %#v, want new DSN plus independent suppression", result)
	}

	assertIssue4RecipientState(t, ctx, db, recipientID, "delivered", false, false)
	assertIssue4LastEvent(t, ctx, db, recipientID, "delivered", "delivered")
	var auditRows int
	if err := db.QueryRow(ctx, `SELECT COUNT(*)::integer FROM delivery_reconciliations WHERE recipient_id = $1::uuid`, recipientID).Scan(&auditRows); err != nil {
		t.Fatal(err)
	}
	if auditRows != 1 {
		t.Fatalf("reconciliation audit rows = %d, want 1", auditRows)
	}
}

func TestIntegrationFailedDSNResolvesUnreconciledUnknownRecipient(t *testing.T) {
	db := integrationPostgres(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	recipientID, _ := integrationCreateRecipient(t, ctx, db)
	if _, err := db.Exec(ctx, `
		UPDATE recipients SET status = 'unknown', unknown_at = NOW()
		WHERE id = $1::uuid
	`, recipientID); err != nil {
		t.Fatalf("seed unreconciled unknown recipient: %v", err)
	}

	generator, verp := issue4VERP(t, recipientID)
	if _, err := NewRepository(db).ProcessDSN(ctx, generator, verp, issue4FailedReport()); err != nil {
		t.Fatalf("ProcessDSN(): %v", err)
	}
	assertIssue4RecipientState(t, ctx, db, recipientID, "bounced", true, false)
	assertIssue4LastEvent(t, ctx, db, recipientID, "unknown", "bounced")
}

func TestIntegrationFailedDSNDoesNotOverwriteSuppressedRecipient(t *testing.T) {
	db := integrationPostgres(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	recipientID, _ := integrationCreateRecipient(t, ctx, db)
	if _, err := db.Exec(ctx, `UPDATE recipients SET status = 'suppressed' WHERE id = $1::uuid`, recipientID); err != nil {
		t.Fatalf("seed suppressed recipient: %v", err)
	}

	generator, verp := issue4VERP(t, recipientID)
	if _, err := NewRepository(db).ProcessDSN(ctx, generator, verp, issue4FailedReport()); err != nil {
		t.Fatalf("ProcessDSN(): %v", err)
	}
	assertIssue4RecipientState(t, ctx, db, recipientID, "suppressed", false, false)
	assertIssue4LastEvent(t, ctx, db, recipientID, "suppressed", "suppressed")
}

func issue4VERP(t *testing.T, recipientID string) (*bounce.Generator, string) {
	t.Helper()
	generator, err := bounce.NewGenerator("bounces.example.test", []byte(strings.Repeat("i", 32)))
	if err != nil {
		t.Fatalf("create bounce generator: %v", err)
	}
	verp, err := generator.AddressForRecipient(recipientID)
	if err != nil {
		t.Fatalf("create VERP address: %v", err)
	}
	return generator, verp
}

func issue4FailedReport() []byte {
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

func assertIssue4RecipientState(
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

func assertIssue4LastEvent(t *testing.T, ctx context.Context, db *pgxpool.Pool, recipientID, wantFrom, wantTo string) {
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
