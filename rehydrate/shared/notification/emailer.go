package notification

import (
	"context"
	"github.com/pennsieve/rehydration-service/shared/models"
)

// PennsieveDomainKey is the environment variable holding the Pennsieve domain.
const PennsieveDomainKey = "PENNSIEVE_DOMAIN"

type Emailer interface {
	// SendRehydrationComplete emails the user that their rehydration is ready.
	// requestID identifies this rehydration request; it is the email-service
	// dedupe id so that a user re-requesting an already-completed rehydration
	// still gets an email (identical content would otherwise be suppressed).
	SendRehydrationComplete(ctx context.Context, dataset models.Dataset, user models.User, rehydrationLocation string, requestID string) error
	SendRehydrationFailed(ctx context.Context, dataset models.Dataset, user models.User, requestID string) error
}
