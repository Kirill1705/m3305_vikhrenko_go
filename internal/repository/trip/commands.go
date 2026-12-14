package trip

import (
	"context"
	"fmt"

	"github.com/google/uuid"

	"github.com/Kirill1705/m3305_vikhrenko_go/internal/infra/postgres/transaction"
)

func (repository *Repository) ClaimCommand(ctx context.Context, commandID, tripID uuid.UUID) (bool, error) {
	tx := transaction.FromContext(ctx)
	if tx == nil {
		return false, fmt.Errorf("claim command requires a transaction")
	}
	ctx, cancel := context.WithTimeout(ctx, repository.queryTimeout)
	defer cancel()
	const query = `INSERT INTO processed_commands (command_id, trip_id)
		VALUES ($1, $2) ON CONFLICT (command_id) DO NOTHING`
	result, err := tx.Exec(ctx, query, commandID, tripID)
	if err != nil {
		return false, fmt.Errorf("claim command: %w", err)
	}
	return result.RowsAffected() == 1, nil
}
