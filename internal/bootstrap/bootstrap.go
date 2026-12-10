// Package bootstrap mints one Kubernetes bootstrap token per VM. The only
// cluster call it makes is Secrets("kube-system").Create.
package bootstrap

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	// Namespace holds every bootstrap token Secret.
	Namespace = "kube-system"
	// SecretType is the type of a bootstrap token Secret.
	SecretType = "bootstrap.kubernetes.io/token" // #nosec G101 -- a type name

	// ManagedByValue is the value of the app.kubernetes.io/managed-by label.
	ManagedByValue = "one-autoscaler-provider"
	// VMAnnotation names the VM a token was minted for.
	VMAnnotation = "one-autoscaler-provider/vm-id"

	idLen       = 6
	secretLen   = 16
	maxAttempts = 3
	alphabet    = "abcdefghijklmnopqrstuvwxyz0123456789"
)

// Creator is the single Secret operation the minter needs. It is narrower
// than SecretInterface on purpose: nothing here can read or delete.
type Creator interface {
	Create(ctx context.Context, s *corev1.Secret, opts metav1.CreateOptions) (*corev1.Secret, error)
}

// Token is a minted bootstrap token. Its String form omits the secret, so
// logging a Token never leaks it.
type Token struct {
	ID      string
	secret  string
	Expires time.Time
}

// Value returns "<id>.<secret>", the string a node presents.
func (t Token) Value() string { return t.ID + "." + t.secret }

// String returns the token id only.
func (t Token) String() string { return t.ID }

// Minter creates bootstrap token Secrets and records each in its Registry.
type Minter struct {
	secrets Creator
	ttl     time.Duration
	groups  []string
	log     *slog.Logger
	now     func() time.Time
	reg     *Registry
}

// New returns a Minter whose tokens live for ttl and carry groups. now may be
// nil for the wall clock; log may be nil.
func New(secrets Creator, ttl time.Duration, groups []string, log *slog.Logger,
	now func() time.Time) *Minter {
	if now == nil {
		now = time.Now
	}
	if log == nil {
		log = slog.Default()
	}
	return &Minter{secrets: secrets, ttl: ttl, groups: groups, log: log, now: now,
		reg: NewRegistry(now)}
}

// Registry returns the ids of the tokens minted so far, by VM name.
func (m *Minter) Registry() *Registry { return m.reg }

// randString returns n characters of alphabet, each drawn uniformly.
func randString(n int) (string, error) {
	limit := big.NewInt(int64(len(alphabet)))
	b := make([]byte, n)
	for i := range b {
		v, err := rand.Int(rand.Reader, limit)
		if err != nil {
			return "", err
		}
		b[i] = alphabet[v.Int64()]
	}
	return string(b), nil
}

// secretFor builds the Secret of a token. Values go in Data, never
// StringData.
func (m *Minter) secretFor(id, secret string, exp time.Time, vmID int) *corev1.Secret {
	vm := strconv.Itoa(vmID)
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "bootstrap-token-" + id,
			Namespace:   Namespace,
			Labels:      map[string]string{"app.kubernetes.io/managed-by": ManagedByValue},
			Annotations: map[string]string{VMAnnotation: vm},
		},
		Type: corev1.SecretType(SecretType),
		Data: map[string][]byte{
			"token-id":                       []byte(id),
			"token-secret":                   []byte(secret),
			"expiration":                     []byte(exp.UTC().Format(time.RFC3339)),
			"usage-bootstrap-authentication": []byte("true"),
			"auth-extra-groups":              []byte(strings.Join(m.groups, ",")),
			"description":                    []byte("one-autoscaler-provider VM " + vm),
		},
	}
}

// failureCategory names a failed create with a constant of this package, so
// no text from the API reaches an error or a log. Unknown reasons are generic.
func failureCategory(err error) string {
	switch apierrors.ReasonForError(err) {
	case metav1.StatusReasonForbidden:
		return "Forbidden"
	case metav1.StatusReasonUnauthorized:
		return "Unauthorized"
	case metav1.StatusReasonInvalid:
		return "Invalid"
	case metav1.StatusReasonTimeout, metav1.StatusReasonServerTimeout:
		return "Timeout"
	case metav1.StatusReasonTooManyRequests:
		return "TooManyRequests"
	case metav1.StatusReasonServiceUnavailable:
		return "ServiceUnavailable"
	case metav1.StatusReasonInternalError:
		return "InternalError"
	default:
		return "request failed"
	}
}

// Mint creates a token Secret for the VM and records its id under vmName. A
// name clash retries with a fresh id, up to three attempts. The secret is
// never logged.
func (m *Minter) Mint(ctx context.Context, vmID int, vmName string) (Token, error) {
	exp := m.now().UTC().Add(m.ttl).Truncate(time.Second)
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		id, err := randString(idLen)
		if err != nil {
			return Token{}, fmt.Errorf("bootstrap token id: %w", err)
		}
		secret, err := randString(secretLen)
		if err != nil {
			return Token{}, fmt.Errorf("bootstrap token secret: %w", err)
		}
		// The token is usable no earlier than this create call.
		minted := m.now()
		_, err = m.secrets.Create(ctx, m.secretFor(id, secret, exp, vmID), metav1.CreateOptions{})
		if apierrors.IsAlreadyExists(err) {
			continue
		}
		if err != nil {
			// An API or admission message can echo the Secret, so only the
			// status reason is kept.
			if cerr := ctx.Err(); cerr != nil {
				return Token{}, fmt.Errorf("create bootstrap token secret: %w", cerr)
			}
			return Token{}, fmt.Errorf("create bootstrap token secret: %s", failureCategory(err))
		}
		m.reg.Record(id, vmName, minted, exp)
		m.log.Info("bootstrap token minted", "token_id", id,
			"expires", exp.Format(time.RFC3339), "vm", vmID, "name", vmName)
		return Token{ID: id, secret: secret, Expires: exp}, nil
	}
	return Token{}, errors.New("create bootstrap token secret: id clashed " +
		strconv.Itoa(maxAttempts) + " times")
}
