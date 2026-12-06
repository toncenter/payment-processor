package store

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// ReserveSend atomically selects one sender for this attempt across workers.
// An unexpired reservation survives restarts and prevents a second message.
func ReserveSend(ctx context.Context, db *pgxpool.Pool, addr []byte, attempts int, now, until time.Time) (bool, error) {
	tag, err := db.Exec(ctx, `update wallets set send_until = $2, send_attempts = send_attempts + 1
		where address = $1 and send_attempts = $3 and (send_until is null or send_until <= $4)`, addr, until, attempts, now)
	return tag.RowsAffected() == 1, err
}
