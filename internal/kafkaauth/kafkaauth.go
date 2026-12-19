// Package kafkaauth builds franz-go connection options for the target
// environment: plaintext for local Redpanda, TLS + SASL/AWS_MSK_IAM for MSK.
//
// With IAM auth there are no Kafka passwords to store or rotate: the pod's
// EKS Pod Identity role (see terraform/iam.tf) signs each connection.
package kafkaauth

import (
	"context"
	"crypto/tls"
	"fmt"

	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/aws"
)

// Opts returns client options for mechanism "" / "none" (plaintext) or
// "aws-msk-iam" (TLS + IAM). Credentials come from the default AWS chain
// (Pod Identity on EKS) and are refreshed by the SDK on every new connection.
func Opts(ctx context.Context, mechanism string) ([]kgo.Opt, error) {
	switch mechanism {
	case "", "none":
		return nil, nil
	case "aws-msk-iam":
		cfg, err := awsconfig.LoadDefaultConfig(ctx)
		if err != nil {
			return nil, fmt.Errorf("aws config: %w", err)
		}
		auth := aws.ManagedStreamingIAM(func(ctx context.Context) (aws.Auth, error) {
			c, err := cfg.Credentials.Retrieve(ctx)
			if err != nil {
				return aws.Auth{}, err
			}
			return aws.Auth{AccessKey: c.AccessKeyID, SecretKey: c.SecretAccessKey, SessionToken: c.SessionToken}, nil
		})
		return []kgo.Opt{
			kgo.SASL(auth),
			kgo.DialTLSConfig(&tls.Config{MinVersion: tls.VersionTLS12}),
		}, nil
	default:
		return nil, fmt.Errorf("unknown KAFKA_SASL_MECHANISM %q (want none or aws-msk-iam)", mechanism)
	}
}
