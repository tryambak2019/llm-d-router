/*
Copyright 2026 The llm-d Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package agentidentity

import (
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestActorJWTVerifierAuthenticatesIdentityAndRejectsForgery(t *testing.T) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	encode := base64.RawURLEncoding.EncodeToString
	jwks, err := json.Marshal(jwkSet{Keys: []jwk{{
		KeyType: "RSA", KeyID: "key-a", Use: "sig", Alg: "RS256",
		N: encode(key.N.Bytes()), E: encode(big.NewInt(int64(key.E)).Bytes()),
	}}})
	require.NoError(t, err)
	jwksFile := filepath.Join(t.TempDir(), "jwks.json")
	require.NoError(t, os.WriteFile(jwksFile, jwks, 0o600))
	verifier, err := newActorJWTVerifier(ActorJWTParameters{
		Issuer: "https://issuer.test", Audience: "llm-d-router", JWKSFile: jwksFile,
	})
	require.NoError(t, err)
	now := time.Unix(1_800_000_000, 0)
	verifier.now = func() time.Time { return now }

	token := signActorJWT(t, key, map[string]any{
		"iss": "https://issuer.test", "sub": "actor/tenant-a/actor-a", "aud": []string{"llm-d-router"},
		"exp": now.Add(time.Minute).Unix(), "nbf": now.Add(-time.Minute).Unix(),
		"actor.ate.dev": map[string]any{"atespace": "tenant-a", "actorName": "actor-a", "actorUID": "uid-a"},
	})
	actor, err := verifier.Verify(map[string]string{"authorization": "Bearer " + token})
	require.NoError(t, err)
	require.Equal(t, AgentSubstrateIdentity{Atespace: "tenant-a", ActorName: "actor-a", ActorUID: "uid-a"}, actor)

	parts := []byte(token)
	parts[len(parts)-1] ^= 1
	_, err = verifier.Verify(map[string]string{"authorization": "Bearer " + string(parts)})
	require.ErrorContains(t, err, "signature")
}

func signActorJWT(t *testing.T, key *rsa.PrivateKey, claims map[string]any) string {
	t.Helper()
	header, err := json.Marshal(map[string]any{"alg": "RS256", "kid": "key-a", "typ": "JWT"})
	require.NoError(t, err)
	payload, err := json.Marshal(claims)
	require.NoError(t, err)
	encode := base64.RawURLEncoding.EncodeToString
	input := encode(header) + "." + encode(payload)
	digest := sha256.Sum256([]byte(input))
	signature, err := rsa.SignPKCS1v15(rand.Reader, key, crypto.SHA256, digest[:])
	require.NoError(t, err)
	return input + "." + encode(signature)
}
