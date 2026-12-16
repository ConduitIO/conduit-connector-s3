// Copyright © 2022 Meroxa, Inc.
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

package writer

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"path"
	"strings"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"github.com/conduitio/conduit-commons/opencdc"
	s3config "github.com/conduitio/conduit-connector-s3/config"
	"github.com/conduitio/conduit-connector-s3/destination/format"
	"github.com/conduitio/conduit-connector-s3/internal/logsafe"
	"github.com/google/uuid"
)

// S3FilesWrittenLength defines the number of last filenames an S3 Writer keep
// track of when storing files in S3. This is only used in tests.
const S3FilesWrittenLength = 100

// S3 writer stores batch bytes into an S3 bucket as a file.
type S3 struct {
	KeyPrefix    string
	Bucket       string
	Position     opencdc.Position
	Error        error
	FilesWritten []string
	Client       *s3.Client
	auth         s3config.Auth

	// ServerSideEncryption is sent with every PutObject when not empty.
	ServerSideEncryption types.ServerSideEncryption
	// SSEKMSKeyID is sent with every PutObject when not empty.
	SSEKMSKeyID string

	// ConditionalWrites sends If-None-Match: * with every PutObject, so that
	// the store refuses to replace an existing object instead of silently
	// overwriting it.
	ConditionalWrites bool
	// NoACL sends no x-amz-acl header (see S3Config.NoACL).
	NoACL bool

	// id is random per writer and seq counts its writes: together they make
	// every key unique by construction (see objectName).
	id  string
	seq atomic.Uint64
	now func() time.Time
}

// ErrKeyExists is the stable error code of a PutObject the store refused
// because an object with the key already exists (If-None-Match: *). Keys are
// unique by construction, so this means another writer used the same key: the
// write fails loudly and the records are not acknowledged, instead of
// replacing an object whose records were acknowledged earlier.
var ErrKeyExists = errors.New("s3.destination.key_exists")

// ErrConditionalConflict is the stable error code of a conditional PutObject
// that the store refused because a conflicting operation on the same key was
// in progress (AWS: 409 ConditionalRequestConflict). It is transient: the
// records are not acknowledged, and a retry writes them under a new key.
var ErrConditionalConflict = errors.New("s3.destination.conditional_conflict")

// ErrConditionalWritesUnsupported is the stable error code of a store that
// does not support conditional PutObject (If-None-Match: *).
var ErrConditionalWritesUnsupported = errors.New("s3.destination.conditional_writes_unsupported")

// ErrConditionalWritesIgnored is the stable error code of a store that accepted
// a second PutObject with If-None-Match: * on a key that already existed. Such a
// store overwrites silently, so the protection of conditionalWrites does not
// exist there: Open refuses instead of running without it.
var ErrConditionalWritesIgnored = errors.New("s3.destination.conditional_writes_ignored")

// ErrReservedKey is the stable error code of a write refused because its key
// would have the shape of a probe object, which sources skip.
var ErrReservedKey = errors.New("s3.destination.reserved_key")

// ErrConditionalProbeFailed is the stable error code of an Open probe whose
// outcome could not be classified (for example a denied PutObject under the
// probe prefix): the connector cannot tell whether the store enforces
// If-None-Match: *, so it does not start.
var ErrConditionalProbeFailed = errors.New("s3.destination.conditional_probe_failed")

// ProbePrefix is the directory, under the key prefix, where Open writes its
// conditional-write probe objects.
const ProbePrefix = s3config.ProbeDir

// errCodePreconditionFailed is the S3 error code of a refused condition.
const errCodePreconditionFailed = "PreconditionFailed"

var _ Writer = (*S3)(nil)

// S3Config is a type used to initialize an S3 Writer
type S3Config struct {
	// AccessKeyID and SecretAccessKey are static credentials. Leave both empty
	// to use the AWS SDK default credential chain.
	AccessKeyID     string
	SecretAccessKey string
	SessionToken    string
	Region          string
	Bucket          string
	KeyPrefix       string
	// Endpoint is the S3-compatible endpoint to connect to (for example
	// http://localhost:9000 for MinIO). Empty means the default AWS endpoints.
	Endpoint string
	// PathStyle enables path-style addressing (http://endpoint/bucket/key).
	// Required by S3-compatible stores that do not support virtual-hosted
	// addressing, such as the default MinIO setup (started without
	// MINIO_DOMAIN), which ignores the bucket in the host name and takes the
	// first path segment as the bucket instead: PutObject then fails with a
	// 404 NoSuchBucket when a key prefix is configured, and with a 400
	// MalformedXML when it is not -- the shape reported in
	// https://github.com/ConduitIO/conduit-connector-s3/issues/963.
	PathStyle bool
	// ServerSideEncryption is the encryption mode requested for every object.
	// Empty sends no header, so the bucket's default encryption applies. An
	// explicit header takes precedence over the bucket default (#1047).
	ServerSideEncryption types.ServerSideEncryption
	// SSEKMSKeyID is the KMS key for aws:kms and aws:kms:dsse. Empty lets S3
	// use the bucket's default key or the AWS managed key.
	SSEKMSKeyID string
	// ConditionalWrites sends If-None-Match: * with every PutObject.
	ConditionalWrites bool
	// RoleARN and ExternalID assume a role with the static keys
	// (aws.assumeRole.*).
	RoleARN    string
	ExternalID string
	// NoACL sends no x-amz-acl header. Layout security-lake sets it: a
	// Security Lake bucket's ownership setting decides the ACL, and the
	// writes verified against a real lake sent none (#3807, SL7).
	NoACL bool
}

// NewS3 takes an S3Config reference and produces an S3 Writer. The client is
// built by s3config.NewS3Client, the same path the source uses, so credential
// selection and the ambient-credentials policy cannot drift between them.
func NewS3(ctx context.Context, cfg *S3Config) (*S3, error) {
	client, auth, err := s3config.NewS3Client(ctx, s3config.ClientParams{
		AccessKeyID:     cfg.AccessKeyID,
		SecretAccessKey: cfg.SecretAccessKey,
		SessionToken:    cfg.SessionToken,
		Region:          cfg.Region,
		Bucket:          cfg.Bucket,
		Endpoint:        cfg.Endpoint,
		PathStyle:       cfg.PathStyle,
		RoleARN:         cfg.RoleARN,
		ExternalID:      cfg.ExternalID,
	}, s3config.PurposeOpen)
	if err != nil {
		return nil, err
	}

	id, err := newWriterID()
	if err != nil {
		return nil, err
	}

	return &S3{
		Bucket:            cfg.Bucket,
		KeyPrefix:         cfg.KeyPrefix,
		FilesWritten:      make([]string, 0, S3FilesWrittenLength),
		ConditionalWrites: cfg.ConditionalWrites,
		NoACL:             cfg.NoACL,
		id:                id,
		now:               time.Now,

		ServerSideEncryption: cfg.ServerSideEncryption,
		SSEKMSKeyID:          cfg.SSEKMSKeyID,
		Client:               client,
		auth:                 auth,
	}, nil
}

// Write stores the batch on AWS S3 as a file
func (w *S3) Write(ctx context.Context, batch *Batch) error {
	// A refused record leaves the bytes of the records before it: store
	// those, then report the refusal (see Batch.Bytes).
	batchBytes, refused := batch.Bytes()
	var re *format.RecordError
	if refused != nil && !errors.As(refused, &re) {
		return refused
	}
	if len(batchBytes) == 0 {
		if refused == nil && len(batch.Records) > 0 {
			// Records that encode to nothing would be acked without being
			// stored (invariant 1); the format checks make this unreachable,
			// so it is a bug if it happens.
			return fmt.Errorf("%d records encoded to an empty object; not writing or acknowledging them", len(batch.Records))
		}
		return refused
	}

	key := w.objectName(batch.Format.Ext())

	// path.Join drops empty elements, so no prefix and no directory give
	// the bare name as before.
	key = path.Join(w.KeyPrefix, batch.Dir, key)
	// Invariant 6: the source skips keys of the probe shape. Object names are
	// never UUIDs, so this cannot happen; it fails closed if it ever does.
	if s3config.IsProbeKey(key) {
		return fmt.Errorf("%w: the object key would match the reserved probe shape %s/<uuid>", ErrReservedKey, ProbePrefix)
	}

	input := w.putInput(key, batchBytes, batch.Format.MimeType())

	_, err := w.Client.PutObject(ctx, input)
	if err != nil {
		// Invariant 1: the error is returned, so the batch is not acked. A
		// refused redirect or dial is a refused write, not a dropped record.
		// Under ambient credentials, w.auth.Scrub removes AWS identity details
		// from the text the pipeline author sees; with static keys it is a
		// no-op.
		if err := w.conditionalWriteError(err, key); err != nil {
			return w.auth.Scrub(ctx, err)
		}
		var apiErr smithy.APIError
		if w.SSEKMSKeyID != "" && errors.As(err, &apiErr) {
			// KMS problems (unknown key, key in another region, no
			// kms:GenerateDataKey permission) come back from S3 as plain API
			// errors; name the setting so the fix is findable.
			return w.auth.Scrub(ctx, fmt.Errorf("PutObject with server-side encryption %s and KMS key %q (config aws.sseKmsKeyId) failed; if the error concerns the key, check that it exists in the bucket's region and that these credentials may use it: %w",
				w.ServerSideEncryption, w.SSEKMSKeyID, err))
		}
		return w.auth.Scrub(ctx, err)
	}

	// Log written file names in here so we could access those files in tests.
	// Also, truncate to last 100 elements to prevent memory leaks in
	// production.
	w.FilesWritten = append(w.FilesWritten, key)
	if len(w.FilesWritten) > S3FilesWrittenLength {
		w.FilesWritten = w.FilesWritten[len(w.FilesWritten)-S3FilesWrittenLength:]
	}

	// Invariant 1: only the records in the object PutObject just confirmed
	// are reported as written; a refused record and everything after it are
	// left to the caller to nack (Batch.Written).
	if n := batch.Written(refused); n > 0 {
		w.Position = batch.Records[n-1].Position
	}

	return refused
}

// putInput builds the PutObject of one object, with the encryption and
// conditional headers of this writer. The Open probe uses it too, so the probe
// is refused or accepted by exactly the bucket policy the real writes meet.
func (w *S3) putInput(key string, body []byte, contentType string) *s3.PutObjectInput {
	input := &s3.PutObjectInput{
		Bucket:             aws.String(w.Bucket),
		Key:                aws.String(key),
		ACL:                types.ObjectCannedACLPrivate, // TODO: config?
		Body:               bytes.NewReader(body),
		ContentLength:      aws.Int64(int64(len(body))),
		ContentType:        aws.String(contentType),
		ContentDisposition: aws.String("attachment"),
	}
	// No encryption header unless one is configured: an explicit header
	// overrides the bucket's default encryption, and the hardcoded AES256 that
	// used to be here silently replaced an SSE-KMS bucket default with SSE-S3
	// (#1047).
	if w.ServerSideEncryption != "" {
		input.ServerSideEncryption = w.ServerSideEncryption
	}
	if w.SSEKMSKeyID != "" {
		input.SSEKMSKeyId = aws.String(w.SSEKMSKeyID)
	}
	if w.NoACL {
		input.ACL = ""
	}
	if w.ConditionalWrites {
		// Invariant 1 and 3: never replace an object whose records may
		// already be acknowledged. Keys are unique by construction; this makes
		// any collision that still happens fail loudly instead.
		input.IfNoneMatch = aws.String("*")
	}
	return input
}

// errCodeNoBucketEncryption is the S3 error code of GetBucketEncryption for a
// bucket without a default encryption configuration.
const errCodeNoBucketEncryption = "ServerSideEncryptionConfigurationNotFoundError"

// BucketDefaultEncryption returns the algorithm of the bucket's default
// encryption ("AES256", "aws:kms", ...), or "" if the bucket has none. Any other
// failure (no s3:GetEncryptionConfiguration permission, a store without the
// API) is returned as an error; callers treat it as "unknown".
func (w *S3) BucketDefaultEncryption(ctx context.Context) (string, error) {
	out, err := w.Client.GetBucketEncryption(ctx, &s3.GetBucketEncryptionInput{Bucket: aws.String(w.Bucket)})
	if err != nil {
		var apiErr smithy.APIError
		if errors.As(err, &apiErr) && apiErr.ErrorCode() == errCodeNoBucketEncryption {
			return "", nil
		}
		return "", err
	}
	if out.ServerSideEncryptionConfiguration == nil {
		return "", nil
	}
	for _, r := range out.ServerSideEncryptionConfiguration.Rules {
		if r.ApplyServerSideEncryptionByDefault != nil && r.ApplyServerSideEncryptionByDefault.SSEAlgorithm != "" {
			return string(r.ApplyServerSideEncryptionByDefault.SSEAlgorithm), nil
		}
	}
	return "", nil
}

// objectName returns the name of the next object: the write time in
// nanoseconds (so objects sort by write time, as before), a random id of this
// writer, and the writer's write counter. The id makes keys of different
// writers (two pipelines, two Conduit instances on one bucket and prefix)
// distinct; the counter makes keys of one writer distinct even within one
// clock tick or after the clock stepped back. Keys used to be the timestamp
// alone, so two writers in the same tick overwrote each other (s3#1064).
func (w *S3) objectName(ext string) string {
	// Invariant 1: a key never repeats, so a PutObject never replaces an
	// object whose records were acknowledged.
	return fmt.Sprintf("%d-%s-%d.%s", w.now().UnixNano(), w.id, w.seq.Add(1), ext)
}

// newWriterID returns 64 random bits as 16 hex characters: the chance that
// two writers draw the same id is negligible, and a key also differs by its
// time and counter.
func newWriterID() (string, error) {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("could not generate the writer id: %w", err)
	}
	return hex.EncodeToString(b[:]), nil
}

// conditionalWriteError translates the store's answer to a conditional
// PutObject. It returns nil when err is not about the condition.
func (w *S3) conditionalWriteError(err error, key string) error {
	if !w.ConditionalWrites {
		return nil
	}
	code, msg := "", ""
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		code, msg = apiErr.ErrorCode(), apiErr.ErrorMessage()
	}
	status := 0
	var re interface{ HTTPStatusCode() int }
	if errors.As(err, &re) {
		status = re.HTTPStatusCode()
	}
	switch {
	case code == errCodePreconditionFailed || status == http.StatusPreconditionFailed:
		// Invariant 1: the records are nacked, never acked against an
		// object this write did not create.
		return fmt.Errorf("%w: the object already exists (bucket %q, key hash %s), so it was not overwritten and the records are not acknowledged. "+
			"Either another writer used the same key, or the AWS SDK retried this writer's own PutObject after its response was lost and the first attempt had succeeded: "+
			"then the records are stored once already, and redelivering them writes a duplicate under a new key (at-least-once): %w",
			ErrKeyExists, w.Bucket, logsafe.KeyHash([]byte(key)), err)
	case code == "ConditionalRequestConflict" || status == http.StatusConflict:
		return fmt.Errorf("%w: the store refused the conditional PutObject of the object with key hash %s because a conflicting operation on that key was in progress; "+
			"this is transient: the records are not acknowledged, and a retry writes them under a new key: %w",
			ErrConditionalConflict, logsafe.KeyHash([]byte(key)), err)
	case code == "NotImplemented" || status == http.StatusNotImplemented,
		(code == "InvalidArgument" || code == "InvalidRequest" || status == http.StatusBadRequest || status == http.StatusMethodNotAllowed) && mentionsCondition(msg):
		return fmt.Errorf("%w: the store does not support conditional writes (If-None-Match: *): %s; set conditionalWrites to false to write without them (keys stay unique by construction): %w",
			ErrConditionalWritesUnsupported, code, err)
	}
	return nil
}

// mentionsCondition reports whether an error message refers to the
// conditional header. Only then is a 400 or 405 taken as "conditional writes
// unsupported"; any other 400 is an ordinary error.
func mentionsCondition(msg string) bool {
	m := strings.ToLower(msg)
	return strings.Contains(m, "if-none-match") || strings.Contains(m, "conditional")
}

// ProbeConditionalWrites checks that the store enforces If-None-Match: * on
// PutObject. It writes a probe object <prefix>/.conduit-probe/<uuid> twice with
// the header and expects the second write to be refused with 412. It returns
// nil only for that outcome; a store that accepts the second write returns
// ErrConditionalWritesIgnored, and an outcome it cannot classify returns
// ErrConditionalProbeFailed (or the unsupported / conflict codes of
// conditionalWriteError). The probe object is deleted afterwards; a failed
// delete is not an error of the probe and is returned as cleanupErr with the
// probe key, so the caller can log where it lives.
//
// It does nothing when ConditionalWrites is off.
func (w *S3) ProbeConditionalWrites(ctx context.Context, endpoint string) (probeKey string, cleanupErr, err error) {
	if !w.ConditionalWrites {
		return "", nil, nil
	}
	probeKey = path.Join(w.KeyPrefix, ProbePrefix, uuid.NewString())
	defer func() {
		// Best effort, with its own deadline so a cancelled Open still tries.
		dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		if _, derr := w.Client.DeleteObject(dctx, &s3.DeleteObjectInput{Bucket: aws.String(w.Bucket), Key: aws.String(probeKey)}); derr != nil {
			cleanupErr = w.auth.Scrub(ctx, derr)
		}
	}()

	put := func() error {
		_, perr := w.Client.PutObject(ctx, w.putInput(probeKey, []byte("conduit-probe"), "text/plain"))
		return perr
	}
	where := fmt.Sprintf("bucket %q, endpoint %q", w.Bucket, endpoint)

	if perr := put(); perr != nil {
		if isPreconditionFailed(perr) {
			// A unique key refused as existing: the store enforces the
			// condition (the SDK retried a write whose response was lost).
			return probeKey, nil, nil
		}
		return probeKey, nil, w.auth.Scrub(ctx, w.probeError(perr, where, "first"))
	}
	perr := put()
	// Invariant 1 and 3: without an enforced condition a redelivered batch
	// could replace an object whose records were acknowledged.
	// guard: conditional-write-probe tests=TestProbeConditionalWrites_IgnoredIsRefused|TestDestination_Open_RefusesStoreIgnoringConditionalWrites pkgs=./destination
	if perr == nil {
		return probeKey, nil, fmt.Errorf("%w: the store ignored If-None-Match: * and overwrote an existing object (%s), so conditional writes give no protection there. "+
			"Use a store that enforces conditional PutObject, or set conditionalWrites to false to accept unconditional writes (keys stay unique by construction, but a key collision would overwrite an acknowledged object silently)",
			ErrConditionalWritesIgnored, where)
	}
	switch {
	case isPreconditionFailed(perr):
		return probeKey, nil, nil
	default:
		return probeKey, nil, w.auth.Scrub(ctx, w.probeError(perr, where, "second"))
	}
}

func isPreconditionFailed(err error) bool {
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) && apiErr.ErrorCode() == errCodePreconditionFailed {
		return true
	}
	var re interface{ HTTPStatusCode() int }
	return errors.As(err, &re) && re.HTTPStatusCode() == http.StatusPreconditionFailed
}

// probeError classifies a failed probe write. The codes the real write path
// uses keep their meaning; anything else is ErrConditionalProbeFailed.
func (w *S3) probeError(err error, where, which string) error {
	if cerr := w.conditionalWriteError(err, ProbePrefix); cerr != nil {
		return fmt.Errorf("conditional-write probe (%s): %w", where, cerr)
	}
	return fmt.Errorf("%w: the %s probe PutObject of %s/%s failed, so Open cannot tell whether the store enforces If-None-Match: * (%s); "+
		"grant s3:PutObject and s3:DeleteObject on that prefix, or set conditionalWrites to false: %w",
		ErrConditionalProbeFailed, which, w.KeyPrefix, ProbePrefix, where, err)
}

// LastPosition returns the last persisted position
func (w *S3) LastPosition() opencdc.Position {
	return w.Position
}
