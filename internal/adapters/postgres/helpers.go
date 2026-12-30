package postgres

import (
	"errors"
	"fmt"
	"math"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/farhanalimohammadi/GO-WebHook/internal/domain"
)

const pgCodeUniqueViolation = "23505"

func parseUUID(raw, fieldName string) (uuid.UUID, error) {
	u, err := uuid.Parse(raw)
	if err != nil {
		return uuid.Nil, domain.InvalidInput(fmt.Sprintf("invalid %s format", fieldName), err)
	}
	return u, nil
}

func toNullableUUID(raw *domain.EndpointID, fieldName string) (pgtype.UUID, error) {
	if raw == nil || raw.IsEmpty() {
		return pgtype.UUID{Valid: false}, nil
	}
	u, err := parseUUID(raw.String(), fieldName)
	if err != nil {
		return pgtype.UUID{}, err
	}
	return pgtype.UUID{Bytes: u, Valid: true}, nil
}

func clampInt32(v int) int32 {
	if v > math.MaxInt32 {
		return math.MaxInt32
	}
	if v < math.MinInt32 {
		return math.MinInt32
	}
	return int32(v)
}

func pgInt4ToPtr(v pgtype.Int4) *int {
	if !v.Valid {
		return nil
	}
	n := int(v.Int32)
	return &n
}

func pgTextToPtr(v pgtype.Text) *string {
	if !v.Valid {
		return nil
	}
	s := v.String
	return &s
}

func mapPGError(err error, notFoundMsg string) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.NotFound(notFoundMsg, err)
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == pgCodeUniqueViolation {
		return domain.Conflict("resource already exists", err)
	}
	return domain.Internal("database operation failed", err)
}
