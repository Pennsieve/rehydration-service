package handler

import (
	"github.com/pennsieve/rehydration-service/shared"
	"github.com/pennsieve/rehydration-service/shared/expiration"
)

type RehydrationServiceHandlerConfig struct {
	AWSRegion            string
	RehydrationTTLDays   int
	EmailServiceQueueURL string // email-service send queue; rehydration emails are enqueued here
}

func RehydrationServiceHandlerConfigFromEnvironment() (*RehydrationServiceHandlerConfig, error) {
	awsRegion, err := shared.NonEmptyFromEnvVar(shared.AWSRegionKey)
	if err != nil {
		return nil, err
	}
	rehydrationTTLDays, err := shared.IntFromEnvVar(expiration.RehydrationTTLDays)
	if err != nil {
		return nil, err
	}
	emailServiceQueueURL, err := shared.NonEmptyFromEnvVar("EMAIL_SERVICE_QUEUE_URL")
	if err != nil {
		return nil, err
	}
	return &RehydrationServiceHandlerConfig{AWSRegion: awsRegion, RehydrationTTLDays: rehydrationTTLDays, EmailServiceQueueURL: emailServiceQueueURL}, nil
}
