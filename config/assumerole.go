// Copyright © 2026 Meroxa, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package config

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials/stscreds"
	"github.com/aws/aws-sdk-go-v2/service/sts"
)

// Assume-role settings (design: ConduitIO/conduit
// docs/design-documents/20261214-security-data-connectors.md, section 2b and
// decision D8). Amazon Security Lake gives each custom source a role to
// assume, with an external ID; the connector assumes it with the static base
// keys. Ambient base credentials are not combined with a role: that would
// extend the ambient-credential policy, a separate (Tier 1) change.
const (
	ConfigKeyAWSAssumeRoleARN        = "aws.assumeRole.arn"
	ConfigKeyAWSAssumeRoleExternalID = "aws.assumeRole.externalId"

	// assumeRoleSessionName names the role sessions in CloudTrail.
	assumeRoleSessionName = "conduit-connector-s3"
	// assumeRoleRefreshWindow refreshes the assumed credentials this long
	// before they expire (a Security Lake provider role's sessions last one
	// hour, conduit#3807 SL7).
	assumeRoleRefreshWindow = 5 * time.Minute
)

// ErrAssumeRoleFailed is the stable error code of an Open whose AssumeRole
// call was refused: the role is gone (a Security Lake custom source was
// deleted), its trust policy no longer names these base credentials, or the
// external ID is wrong. The connector stops; nothing is written or acked.
var ErrAssumeRoleFailed = errors.New("s3.auth.assume_role_failed")

var roleARNPattern = regexp.MustCompile(`^arn:aws(-[a-z]+)*:iam::[0-9]{12}:role/[A-Za-z0-9+=,.@_/-]{1,512}$`)

// checkAssumeRole validates the assume-role settings against the base
// credentials, without I/O.
func checkAssumeRole(p ClientParams) error {
	if p.RoleARN == "" {
		if p.ExternalID != "" {
			return fmt.Errorf("%s is set without %s: %w", ConfigKeyAWSAssumeRoleExternalID, ConfigKeyAWSAssumeRoleARN, ErrInvalidParameterValue)
		}
		return nil
	}
	if !roleARNPattern.MatchString(p.RoleARN) {
		return fmt.Errorf("%s is not an IAM role ARN (arn:aws:iam::<account>:role/<name>): %w", ConfigKeyAWSAssumeRoleARN, ErrInvalidParameterValue)
	}
	if len(p.ExternalID) > 1224 {
		return fmt.Errorf("%s is longer than STS accepts (1224 characters): %w", ConfigKeyAWSAssumeRoleExternalID, ErrInvalidParameterValue)
	}
	// Invariant: a role is assumed only with explicit base keys; never with
	// the host's ambient identity, which the operator policy does not cover
	// for this use.
	// guard: assume-role-needs-static-keys tests=TestCheckAssumeRole
	if p.AccessKeyID == "" {
		return fmt.Errorf("%s needs %s and %s as the base credentials (assuming a role with ambient credentials is not supported): %w",
			ConfigKeyAWSAssumeRoleARN, ConfigKeyAWSAccessKeyID, ConfigKeyAWSSecretAccessKey, ErrInvalidParameterValue)
	}
	return nil
}

// assumeRole replaces the credentials of cfg (the base keys) with the role's,
// refreshed before they expire. STS is reached at the endpoint override when
// one is set (S3-compatible stores such as MinIO serve STS there).
func assumeRole(cfg aws.Config, p ClientParams) aws.Config {
	client := sts.NewFromConfig(cfg, func(o *sts.Options) {
		if p.Endpoint != "" {
			o.BaseEndpoint = aws.String(p.Endpoint)
		}
	})
	provider := stscreds.NewAssumeRoleProvider(client, p.RoleARN, func(o *stscreds.AssumeRoleOptions) {
		o.RoleSessionName = assumeRoleSessionName
		if p.ExternalID != "" {
			o.ExternalID = aws.String(p.ExternalID)
		}
	})
	cfg.Credentials = aws.NewCredentialsCache(codedProvider{provider}, func(o *aws.CredentialsCacheOptions) {
		o.ExpiryWindow = assumeRoleRefreshWindow
	})
	return cfg
}

// codedProvider gives every AssumeRole failure the stable code
// ErrAssumeRoleFailed, at Open and on each refresh mid-run. A refresh error
// surfaces inside the S3 (or SQS) operation error that needed the
// credentials; errors.Is finds the code through that chain.
type codedProvider struct {
	aws.CredentialsProvider
}

func (p codedProvider) Retrieve(ctx context.Context) (aws.Credentials, error) {
	creds, err := p.CredentialsProvider.Retrieve(ctx)
	// guard: assume-role-refresh-coded tests=TestNewS3Client_AssumeRole
	if err != nil {
		err = fmt.Errorf("%w: %s could not be assumed with the configured base keys (role deleted, trust policy changed, or wrong %s): %w",
			ErrAssumeRoleFailed, ConfigKeyAWSAssumeRoleARN, ConfigKeyAWSAssumeRoleExternalID, err)
	}
	return creds, err
}

// verifyAssumeRole assumes the role once at Open, so a refused role stops the
// connector with ErrAssumeRoleFailed before any read or write.
func verifyAssumeRole(ctx context.Context, cfg aws.Config) error {
	// Invariant: fail closed at Open; a role that cannot be assumed is never
	// discovered on the first write.
	// guard: assume-role-verified-at-open tests=TestNewS3Client_AssumeRole
	if _, err := cfg.Credentials.Retrieve(ctx); err != nil {
		return err // carries ErrAssumeRoleFailed (codedProvider)
	}
	return nil
}

// AWSConfig returns the AWS SDK configuration for the static or assumed
// credentials of p, for the clients other than S3 (SQS, SNS, EventBridge in
// notification mode). It does not handle ambient credentials.
func AWSConfig(ctx context.Context, p ClientParams) (aws.Config, error) {
	if err := checkAssumeRole(p); err != nil {
		return aws.Config{}, err
	}
	cfg, err := LoadAWSConfig(ctx, p.Region, p.AccessKeyID, p.SecretAccessKey, p.SessionToken)
	if err != nil {
		return aws.Config{}, err
	}
	if p.RoleARN != "" {
		cfg = assumeRole(cfg, p)
	}
	return cfg, nil
}
