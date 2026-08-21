package db

import (
	"context"

	"gafka/internal/event"

	"github.com/jackc/pgx/v5"
)

type PostgresStore struct {
	conn *pgx.Conn
}

func NewPostgresStore(ctx context.Context, url string) (*PostgresStore, error) {
	conn, err := pgx.Connect(ctx, url)
	if err != nil {
		return nil, err
	}
	return &PostgresStore{
		conn: conn,
	}, nil
}

func (p *PostgresStore) Close(ctx context.Context) error {
	return p.conn.Close(ctx)
}

func (p *PostgresStore) InsertAuditLog(
	ctx context.Context,
	e event.Event,
) (bool, error) {

	result, err := p.conn.Exec(
		ctx,
		`
        INSERT INTO audit_logs
        (id, event_type, user_id, client_timestamp, server_timestamp)
        VALUES ($1, $2, $3, $4, $5)
        ON CONFLICT (id) DO NOTHING;
        `,
		e.ID,
		e.Type,
		e.UserID,
		e.ClientTimestamp,
		e.ServerTimestamp,
	)

	if err != nil {
		return false, err
	}

	if result.RowsAffected() == 0 {
		return false, nil
	}

	return true, nil
}
