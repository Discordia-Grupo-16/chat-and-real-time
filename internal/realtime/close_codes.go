package realtime

// CloseAccountSuspended se manda cuando identity suspende la cuenta
// (identity.user.suspended). 4400-4499 son terminales: @discordia/realtime no
// reconecta (chat.yaml, contrato D4).
const (
	CloseAccountSuspended       = 4403
	CloseReasonAccountSuspended = "account_suspended"
)
