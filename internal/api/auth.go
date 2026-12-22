package api

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base32"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/sorotrail/sorotrail/internal/apikey"
	"github.com/sorotrail/sorotrail/internal/store"
)

// errInvalidAPIKey is the single unauthenticated response for missing,
// malformed, unknown, revoked, and mismatched keys. Collapsing them
// denies attackers oracle information about which keys exist.
var errInvalidAPIKey = errors.New("missing or invalid API key")

// apiKeyFromRequest extracts the presented API key from the
// Authorization: Bearer header or the X-API-Key header (either is
// accepted; the latter is a convenience for clients that cannot set
// Authorization).
func apiKeyFromRequest(r *http.Request) string {
	if auth := r.Header.Get("Authorization"); auth != "" {
		scheme, creds, found := cutBearer(auth)
		if found && scheme == "Bearer" {
			return creds
		}
	}
	return r.Header.Get("X-API-Key")
}

func cutBearer(auth string) (scheme, creds string, found bool) {
	for i := 0; i < len(auth); i++ {
		if auth[i] == ' ' {
			return auth[:i], auth[i+1:], true
		}
	}
	return auth, "", false
}

// requireAPIKey is the middleware that gates protected routes. It
// resolves the presented key to a stored key and verifies the secret;
// on any failure it writes a 401 before the wrapped handler runs.
func (s *Server) requireAPIKey(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := apiKeyFromRequest(r)
		if key == "" {
			s.writeUnauthorized(w)
			return
		}
		prefix, secret, ok := apikey.Parse(key)
		if !ok {
			s.writeUnauthorized(w)
			return
		}
		now := time.Now()
		stored, cached := s.AuthCache().GetAPIKey(prefix, now)
		if !cached {
			var err error
			stored, err = s.store.LookupAPIKeyByPrefix(r.Context(), prefix)
			if errors.Is(err, store.ErrNotFound) {
				s.writeUnauthorized(w)
				return
			}
			if err != nil {
				s.log.Error("looking up API key", "error", err)
				writeError(w, http.StatusInternalServerError,
					errors.New("checking API key failed"))
				return
			}
			s.AuthCache().PutAPIKey(stored, now)
		}
		if !apikey.VerifySecret(secret, stored.KeyHash) {
			s.writeUnauthorized(w)
			return
		}
		if h := auditHolderFrom(r.Context()); h != nil {
			cp := stored
			h.apiKey = &cp
		}
		next.ServeHTTP(w, r)
	})
}

// writeUnauthorized sends the shared 401 with a WWW-Authenticate
// challenge so clients know how to authenticate.
func (s *Server) writeUnauthorized(w http.ResponseWriter) {
	w.Header().Set("WWW-Authenticate", "Bearer")
	writeError(w, http.StatusUnauthorized, errInvalidAPIKey)
}

// --- Key management handlers ---

// createAPIKeyRequest is the JSON body for POST /apikeys.
type createAPIKeyRequest struct {
	Name string `json:"name"`
}

// createAPIKeyResponse returns the stored key metadata plus the
// plaintext key — the only time the full key is ever visible.
type createAPIKeyResponse struct {
	store.APIKey
	Key string `json:"key"`
}

func (s *Server) handleCreateAPIKey(w http.ResponseWriter, r *http.Request) {
	var req createAPIKeyRequest
	// An empty body is fine (anonymous key); reject malformed JSON.
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil && !errors.Is(err, io.EOF) {
		writeError(w, http.StatusBadRequest, fmt.Errorf("invalid JSON: %w", err))
		return
	}
	if len(req.Name) > 100 {
		writeError(w, http.StatusBadRequest, errors.New("name must be at most 100 characters"))
		return
	}

	key, prefix, secret, err := apikey.Generate()
	if err != nil {
		s.log.Error("generating API key", "error", err)
		writeError(w, http.StatusInternalServerError, errors.New("generating API key failed"))
		return
	}
	hash, err := apikey.HashSecret(secret)
	if err != nil {
		s.log.Error("hashing API key secret", "error", err)
		writeError(w, http.StatusInternalServerError, errors.New("creating API key failed"))
		return
	}

	created, err := s.store.CreateAPIKey(r.Context(), store.APIKey{
		Name:    req.Name,
		Prefix:  prefix,
		KeyHash: hash,
	})
	if errors.Is(err, store.ErrUnsupported) {
		writeError(w, http.StatusNotImplemented, err)
		return
	}
	if err != nil {
		s.log.Error("persisting API key", "error", err)
		writeError(w, http.StatusInternalServerError, errors.New("creating API key failed"))
		return
	}
	writeJSON(w, http.StatusCreated, createAPIKeyResponse{APIKey: created, Key: key})
}

func (s *Server) handleListAPIKeys(w http.ResponseWriter, r *http.Request) {
	keys, err := s.store.ListAPIKeys(r.Context())
	if errors.Is(err, store.ErrUnsupported) {
		writeError(w, http.StatusNotImplemented, err)
		return
	}
	if err != nil {
		s.log.Error("listing API keys", "error", err)
		writeError(w, http.StatusInternalServerError, errors.New("listing API keys failed"))
		return
	}
	writeJSON(w, http.StatusOK, keys)
}

func (s *Server) handleRevokeAPIKey(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(chi.URLParam(r, "id"), 10, 64)
	if err != nil || id <= 0 {
		writeError(w, http.StatusBadRequest, fmt.Errorf("API key id must be a positive integer, got %q", chi.URLParam(r, "id")))
		return
	}
	if err := s.store.RevokeAPIKey(r.Context(), id); err != nil {
		if errors.Is(err, store.ErrUnsupported) {
			writeError(w, http.StatusNotImplemented, err)
			return
		}
		if errors.Is(err, store.ErrNotFound) {
			writeError(w, http.StatusNotFound, fmt.Errorf("API key %d not found", id))
			return
		}
		s.log.Error("revoking API key", "id", id, "error", err)
		writeError(w, http.StatusInternalServerError, errors.New("revoking API key failed"))
		return
	}
	s.notifyAPIKeyInvalidation(r.Context(), id)
	w.WriteHeader(http.StatusNoContent)
}

// API key authentication (#17) and tenant resolution (#48).
//
// A key looks like:
//
//	st_<prefix>_<secret>
//
// prefix is a non-secret 16-character lookup handle stored in the clear and
// indexed; secret is 32 bytes of CSPRNG output. Only SHA-256 of the whole
// string is persisted, so a database disclosure yields no usable
// credentials, and the presented key is compared against that digest in
// constant time.
//
// The prefix exists because the alternative — looking a key up by its hash —
// forces either an index over secret-derived material or a full scan of the
// key table per request. Splitting lookup (prefix, indexed, public) from
// verification (digest, constant-time) keeps authentication a single indexed
// read without ever making the secret searchable.

const (
	keyScheme = "st"
	// keyPrefixLen is the encoded length of 10 random bytes: ceil(80/5) = 16
	// base32 characters, with no padding and no truncation.
	keyPrefixLen   = 16
	keyPrefixBytes = 10
	keySecretLen   = 32
)

// keyEncoding is unpadded base32 (A-Z, 2-7).
//
// base64url would be the reflexive choice and is wrong here: its alphabet
// contains "_", the same character that separates a key's fields, so a
// generated key could not be reliably parsed back into scheme, prefix and
// secret. base32's alphabet excludes both "_" and "-", which makes the
// separator unambiguous — and it matches the encoding Stellar strkeys
// already use, so keys look at home next to the contract IDs beside them.
var keyEncoding = base32.StdEncoding.WithPadding(base32.NoPadding)

// GenerateAPIKey mints a new key, returning the plaintext to hand to the
// operator exactly once, plus the prefix and digest to persist. The
// plaintext is never recoverable afterwards.
func GenerateAPIKey() (plaintext, prefix string, digest []byte, err error) {
	prefixBytes := make([]byte, keyPrefixBytes)
	if _, err := rand.Read(prefixBytes); err != nil {
		return "", "", nil, fmt.Errorf("generating key prefix: %w", err)
	}
	secretBytes := make([]byte, keySecretLen)
	if _, err := rand.Read(secretBytes); err != nil {
		return "", "", nil, fmt.Errorf("generating key secret: %w", err)
	}
	prefix = keyEncoding.EncodeToString(prefixBytes)
	secret := keyEncoding.EncodeToString(secretBytes)
	plaintext = keyScheme + "_" + prefix + "_" + secret
	sum := sha256.Sum256([]byte(plaintext))
	return plaintext, prefix, sum[:], nil
}

// parseAPIKey splits a presented key into its prefix and the digest of the
// whole string. It validates shape only — whether the key is real is
// decided by the constant-time digest comparison, never by this function.
func parseAPIKey(presented string) (prefix string, digest []byte, ok bool) {
	parts := strings.Split(presented, "_")
	if len(parts) != 3 || parts[0] != keyScheme {
		return "", nil, false
	}
	if len(parts[1]) != keyPrefixLen || parts[2] == "" {
		return "", nil, false
	}
	sum := sha256.Sum256([]byte(presented))
	return parts[1], sum[:], true
}

// ParseAPIKeyForBootstrap validates an operator-supplied key and returns the
// parts to persist. It is the exported face of parseAPIKey, used only by the
// bootstrap path in main so that the key format has exactly one definition.
func ParseAPIKeyForBootstrap(key string) (prefix string, digest []byte, ok bool) {
	return parseAPIKey(key)
}

// credentialFromRequest extracts a presented key from either the
// Authorization: Bearer header or X-API-Key. Bearer wins when both are
// present.
func credentialFromRequest(r *http.Request) string {
	if h := r.Header.Get("Authorization"); h != "" {
		if after, found := strings.CutPrefix(h, "Bearer "); found {
			return strings.TrimSpace(after)
		}
	}
	return strings.TrimSpace(r.Header.Get("X-API-Key"))
}

// Principal is the authenticated identity of a request: which tenant it acts
// for and, crucially, what that tenant may read.
//
// Scope is resolved once per request, at authentication time, and every read
// path downstream uses this value rather than re-deriving entitlement. That
// makes the boundary a property of the request rather than a decision each
// handler gets to make (or forget).
type Principal struct {
	Tenant    store.Tenant
	Scope     store.Scope
	KeyID     int64
	KeyPrefix string
	// Untenanted marks the implicit principal of a MULTI_TENANT=false
	// deployment: full access, no key required, no usage accounting. It
	// exists so downstream code can tell "single-tenant mode" apart from
	// "a real tenant that happens to hold wildcard".
	Untenanted bool
}

type principalCtxKey struct{}

// WithPrincipal returns a context carrying p. Exported for tests, which
// exercise handlers without going through the authentication middleware.
func WithPrincipal(ctx context.Context, p Principal) context.Context {
	if h := auditHolderFrom(ctx); h != nil {
		h.hasPrincipal = true
		h.principal = p
	}
	return context.WithValue(ctx, principalCtxKey{}, p)
}

// PrincipalFrom returns the authenticated principal, and whether one was
// present.
//
// A missing principal yields the zero Principal, whose Scope is the zero
// store.Scope — which denies everything. That is the intended behavior for
// a request that somehow reached a handler without passing authentication:
// it reads nothing, rather than reading everything.
func PrincipalFrom(ctx context.Context) (Principal, bool) {
	p, ok := ctx.Value(principalCtxKey{}).(Principal)
	return p, ok
}

// scopeFrom is the single point where a read path obtains its authorization.
// Every event-reading handler funnels through this, so there is exactly one
// line to audit for "where does entitlement come from".
func scopeFrom(ctx context.Context) store.Scope {
	p, ok := PrincipalFrom(ctx)
	if !ok {
		return store.Scope{} // denies everything
	}
	return p.Scope
}

// defaultNetworkLabel renders the network name a response should echo:
// an empty request value reads as the store's "default" network, so the
// caller sees the row's actual key rather than their omitted field's
// empty string.
func defaultNetworkLabel(network string) string {
	if network == "" {
		return "default"
	}
	return network
}

// publicPaths bypass authentication even in multi-tenant mode. These are
// polled by orchestrators that hold no credential, and they report only
// liveness/readiness of the process and its dependencies — no tenant data.
//
// /livez and /readyz belong here for a concrete operational reason: a
// kubelet probe carries no API key, so gating them would leave the pod
// failing readiness forever the moment MULTI_TENANT is turned on. They
// are also the only endpoints where a 401 is indistinguishable from a
// genuinely unhealthy process.
var publicPaths = map[string]bool{
	"/health": true,
	"/livez":  true,
	"/readyz": true,
}

// authenticate resolves the request's principal and rejects unauthenticated
// or unauthorized callers.
//
// In single-tenant mode (the default) it injects a wildcard principal and
// requires no credential, so behavior is bit-for-bit what it was before
// multi-tenancy existed. The middleware is installed unconditionally rather
// than only when multi-tenancy is on, which matters: it guarantees that
// every request arriving at a handler carries a principal, so a handler can
// rely on scopeFrom returning a real answer instead of silently denying.
func (s *Server) authenticate(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if handled, ok := s.authenticateMTLS(w, &r); handled {
			if ok {
				next.ServeHTTP(w, r)
			}
			return
		}
		if !s.multiTenant {
			ctx := WithPrincipal(r.Context(), Principal{
				Scope:      store.WildcardScope(),
				Untenanted: true,
			})
			next.ServeHTTP(w, r.WithContext(ctx))
			return
		}
		if publicPaths[r.URL.Path] {
			next.ServeHTTP(w, r)
			return
		}

		presented := credentialFromRequest(r)
		if presented == "" {
			writeUnauthorized(w, "missing API key")
			return
		}
		prefix, digest, ok := parseAPIKey(presented)
		if !ok {
			writeUnauthorized(w, "malformed API key")
			return
		}

		now := time.Now()
		key, storedDigest, tenant, scope, cached := s.AuthCache().GetTenantAuth(prefix, now)
		if !cached {
			var err error
			key, storedDigest, tenant, err = s.tenants.LookupTenantAPIKey(r.Context(), prefix)
			if errors.Is(err, store.ErrNotFound) {
				writeUnauthorized(w, "unknown or revoked API key")
				return
			}
			if err != nil {
				loggerFromContext(r.Context()).Error("looking up api key", "error", err)
				writeError(w, http.StatusInternalServerError, errors.New("authentication failed"))
				return
			}
		}
		// Constant-time: a byte-by-byte comparison would let an attacker
		// who already knows a valid prefix recover the secret through
		// response timing.
		if subtle.ConstantTimeCompare(digest, storedDigest) != 1 {
			writeUnauthorized(w, "unknown or revoked API key")
			return
		}
		if !tenant.Enabled {
			// Distinct from the unknown-key message on purpose: the caller
			// holds a genuine credential and needs to know the account is
			// suspended rather than the key wrong.
			writeError(w, http.StatusForbidden, errors.New("tenant is disabled"))
			return
		}
		if expectedTenantID, ok := r.Context().Value(expectedMTLSTenantCtxKey{}).(int64); ok && expectedTenantID != tenant.ID {
			writeMTLSRejection(w, http.StatusForbidden, CodeForbidden, "API key tenant does not match client certificate identity")
			return
		}

		if !cached {
			var err error
			scope, err = s.tenantScope(r.Context(), tenant)
			if err != nil {
				loggerFromContext(r.Context()).Error("resolving tenant scope", "tenant", tenant.ID, "error", err)
				writeError(w, http.StatusInternalServerError, errors.New("authentication failed"))
				return
			}
			if key.Prefix == "" {
				key.Prefix = prefix
			}
			s.AuthCache().PutTenantAuth(key, storedDigest, tenant, scope, now)
		}

		// Advisory; a failure here must not deny an otherwise valid request.
		if err := s.tenants.TouchTenantAPIKey(r.Context(), key.ID); err != nil {
			s.log.Debug("recording api key use", "key", key.ID, "error", err)
		}

		ctx := WithPrincipal(r.Context(), Principal{
			Tenant:    tenant,
			Scope:     scope,
			KeyID:     key.ID,
			KeyPrefix: prefix,
		})
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// requireAdmin gates the /admin/* routes on the tenant's admin flag.
//
// In single-tenant mode the implicit principal is untenanted and admin
// endpoints are refused outright: there are no tenants to administer, and
// leaving key-minting reachable on an instance that requires no credential
// would hand anyone who can reach the port the ability to provision access
// for when multi-tenancy is switched on.
func (s *Server) requireAdmin(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p, ok := PrincipalFrom(r.Context())
		if !ok || p.Untenanted {
			writeError(w, http.StatusNotFound,
				errors.New("admin API is available only when MULTI_TENANT=true"))
			return
		}
		if !p.Tenant.Admin {
			writeError(w, http.StatusForbidden, errors.New("admin privileges required"))
			return
		}
		next.ServeHTTP(w, r)
	})
}

// requireTenant gates the tenant self-service routes, which need a real
// tenant to be about.
func (s *Server) requireTenant(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p, ok := PrincipalFrom(r.Context())
		if !ok || p.Untenanted {
			writeError(w, http.StatusNotFound,
				errors.New("tenant API is available only when MULTI_TENANT=true"))
			return
		}
		next.ServeHTTP(w, r)
	})
}

// tenantResolver is a LimitResolver that keys on the authenticated tenant.
type tenantResolver struct {
	defaultRPS   float64
	defaultBurst int
}

func (tr tenantResolver) Resolve(r *http.Request) (string, float64, int, bool) {
	p, ok := PrincipalFrom(r.Context())
	if !ok || p.Untenanted || p.Tenant.ID == 0 {
		return "", 0, 0, false
	}
	rps, burst := tr.defaultRPS, tr.defaultBurst
	overridden := false
	if p.Tenant.RateLimitRPS != nil {
		rps, overridden = *p.Tenant.RateLimitRPS, true
	}
	if p.Tenant.RateLimitBurst != nil {
		burst, overridden = *p.Tenant.RateLimitBurst, true
	}
	if !overridden && (tr.defaultRPS <= 0 || tr.defaultBurst <= 0) {
		return "", 0, 0, false
	}
	return "tenant:" + strconv.FormatInt(p.Tenant.ID, 10), rps, burst, true
}

// TenantLimitResolver returns a LimitResolver that keys the rate limiter on
// the authenticated tenant, applying the tenant's own overrides where set and
// the instance-wide defaults (defaultRPS and defaultBurst) otherwise.
//
// The resolver reports ok=false for unauthenticated and untenanted requests,
// and for tenants with no override on an instance that configured no default —
// which sends them down the IP-keyed path, preserving exactly the pre-#48
// behavior for deployments that never turn any of this on.
func TenantLimitResolver(defaultRPS float64, defaultBurst int) LimitResolver {
	return tenantResolver{defaultRPS: defaultRPS, defaultBurst: defaultBurst}
}

func writeUnauthorized(w http.ResponseWriter, msg string) {
	// RFC 7235 §4.1 requires a challenge on 401.
	w.Header().Set("WWW-Authenticate", `Bearer realm="sorotrail"`)
	writeError(w, http.StatusUnauthorized, errors.New(msg))
}

// ResolveAuth extracts and validates either an API key or an OIDC token from the request, returning a unified Principal.
func ResolveAuth(r *http.Request, oidcVerifier *apikey.OIDCVerifier) (*apikey.Principal, error) {
	authHeader := r.Header.Get("Authorization")
	var token string
	if strings.HasPrefix(authHeader, "Bearer ") {
		token = strings.TrimPrefix(authHeader, "Bearer ")
	}

	if token == "" {
		token = r.Header.Get("X-API-Key")
	}

	if token == "" {
		return nil, http.ErrNoCookie // or appropriate unauthorized error
	}

	// If OIDC verifier is enabled and token looks like a JWT (3 parts separated by dots), try OIDC verification first
	if oidcVerifier != nil && strings.Count(token, ".") == 2 {
		principal, err := oidcVerifier.VerifyToken(r.Context(), token)
		if err == nil && principal != nil {
			return principal,
				nil
		}
	}

	// Fallback to or direct treatment as API key store lookup can be handled by existing API key middleware.
	return nil, http.ErrNoCookie
}
