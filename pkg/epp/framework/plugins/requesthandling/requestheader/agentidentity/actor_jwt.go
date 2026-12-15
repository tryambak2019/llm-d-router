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
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"os"
	"strings"
	"time"
)

// ActorJWTParameters configures fail-closed verification of Substrate actor
// JWTs. JWKSFile is reread for every verification so projected key rotation
// does not require an EPP restart.
type ActorJWTParameters struct {
	Header   string `json:"header,omitempty"`
	Issuer   string `json:"issuer"`
	Audience string `json:"audience"`
	JWKSFile string `json:"jwksFile"`
}

type actorJWTVerifier struct {
	header   string
	issuer   string
	audience string
	jwksFile string
	now      func() time.Time
}

type jwtHeader struct {
	Algorithm string `json:"alg"`
	KeyID     string `json:"kid"`
}

type actorJWTClaims struct {
	Issuer     string          `json:"iss"`
	Subject    string          `json:"sub"`
	Audience   json.RawMessage `json:"aud"`
	Expiration float64         `json:"exp"`
	NotBefore  float64         `json:"nbf"`
	Actor      *struct {
		Atespace  string `json:"atespace"`
		ActorName string `json:"actorName"`
		ActorUID  string `json:"actorUID"`
	} `json:"actor.ate.dev"`
	Worker json.RawMessage `json:"worker-for-actor.ate.dev"`
}

type jwkSet struct {
	Keys []jwk `json:"keys"`
}

type jwk struct {
	KeyType string `json:"kty"`
	KeyID   string `json:"kid"`
	Use     string `json:"use"`
	Alg     string `json:"alg"`
	N       string `json:"n"`
	E       string `json:"e"`
	Curve   string `json:"crv"`
	X       string `json:"x"`
	Y       string `json:"y"`
}

func newActorJWTVerifier(parameters ActorJWTParameters) (*actorJWTVerifier, error) {
	if parameters.Issuer == "" || parameters.Audience == "" || parameters.JWKSFile == "" {
		return nil, errors.New("issuer, audience, and jwksFile are required")
	}
	header := strings.ToLower(strings.TrimSpace(parameters.Header))
	if header == "" {
		header = "authorization"
	}
	verifier := &actorJWTVerifier{header: header, issuer: parameters.Issuer, audience: parameters.Audience, jwksFile: parameters.JWKSFile, now: time.Now}
	if _, err := verifier.keys(); err != nil {
		return nil, err
	}
	return verifier, nil
}

func (v *actorJWTVerifier) Verify(headers map[string]string) (AgentSubstrateIdentity, error) {
	raw := strings.TrimSpace(headers[v.header])
	if strings.EqualFold(v.header, "authorization") {
		const bearer = "Bearer "
		if len(raw) < len(bearer) || !strings.EqualFold(raw[:len(bearer)], bearer) {
			return AgentSubstrateIdentity{}, errors.New("missing actor bearer token")
		}
		raw = strings.TrimSpace(raw[len(bearer):])
	}
	parts := strings.Split(raw, ".")
	if len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
		return AgentSubstrateIdentity{}, errors.New("actor token is not a compact JWT")
	}
	headerBytes, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return AgentSubstrateIdentity{}, errors.New("invalid actor JWT header")
	}
	var header jwtHeader
	if err := json.Unmarshal(headerBytes, &header); err != nil || header.KeyID == "" {
		return AgentSubstrateIdentity{}, errors.New("invalid actor JWT header")
	}
	if header.Algorithm != "RS256" && header.Algorithm != "ES256" && header.Algorithm != "EdDSA" {
		return AgentSubstrateIdentity{}, fmt.Errorf("unsupported actor JWT algorithm %q", header.Algorithm)
	}
	keys, err := v.keys()
	if err != nil {
		return AgentSubstrateIdentity{}, err
	}
	key, ok := keys[header.KeyID]
	if !ok {
		return AgentSubstrateIdentity{}, errors.New("actor JWT signing key is unknown")
	}
	signature, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil || !verifyJWTSignature(header.Algorithm, key, []byte(parts[0]+"."+parts[1]), signature) {
		return AgentSubstrateIdentity{}, errors.New("actor JWT signature is invalid")
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return AgentSubstrateIdentity{}, errors.New("invalid actor JWT payload")
	}
	var claims actorJWTClaims
	if err := json.Unmarshal(payload, &claims); err != nil {
		return AgentSubstrateIdentity{}, errors.New("invalid actor JWT claims")
	}
	if claims.Issuer != v.issuer || !audienceContains(claims.Audience, v.audience) {
		return AgentSubstrateIdentity{}, errors.New("actor JWT issuer or audience is invalid")
	}
	now := float64(v.now().Unix())
	if claims.Expiration == 0 || now >= claims.Expiration || (claims.NotBefore != 0 && now < claims.NotBefore) {
		return AgentSubstrateIdentity{}, errors.New("actor JWT is not currently valid")
	}
	if claims.Actor == nil || len(claims.Worker) != 0 {
		return AgentSubstrateIdentity{}, errors.New("actor JWT must contain only actor.ate.dev identity")
	}
	actor := AgentSubstrateIdentity{Atespace: claims.Actor.Atespace, ActorName: claims.Actor.ActorName, ActorUID: claims.Actor.ActorUID}
	if actor.Atespace == "" || actor.ActorName == "" || actor.ActorUID == "" || claims.Subject != "actor/"+actor.Atespace+"/"+actor.ActorName {
		return AgentSubstrateIdentity{}, errors.New("actor JWT identity is incomplete or inconsistent")
	}
	return actor, nil
}

func (v *actorJWTVerifier) keys() (map[string]crypto.PublicKey, error) {
	contents, err := os.ReadFile(v.jwksFile) //nolint:gosec // Operator-controlled projected public-key file.
	if err != nil {
		return nil, fmt.Errorf("read actor JWKS: %w", err)
	}
	var set jwkSet
	if err := json.Unmarshal(contents, &set); err != nil {
		return nil, fmt.Errorf("decode actor JWKS: %w", err)
	}
	keys := make(map[string]crypto.PublicKey, len(set.Keys))
	for _, wire := range set.Keys {
		if wire.KeyID == "" || (wire.Use != "" && wire.Use != "sig") {
			continue
		}
		key, err := wire.publicKey()
		if err != nil {
			return nil, fmt.Errorf("decode actor JWKS key %q: %w", wire.KeyID, err)
		}
		keys[wire.KeyID] = key
	}
	if len(keys) == 0 {
		return nil, errors.New("actor JWKS contains no signing keys")
	}
	return keys, nil
}

func (j jwk) publicKey() (crypto.PublicKey, error) {
	decode := func(value string) ([]byte, error) { return base64.RawURLEncoding.DecodeString(value) }
	switch j.KeyType {
	case "RSA":
		n, err := decode(j.N)
		if err != nil {
			return nil, err
		}
		eBytes, err := decode(j.E)
		if err != nil || len(eBytes) == 0 || len(eBytes) > 4 {
			return nil, errors.New("invalid RSA exponent")
		}
		e := 0
		for _, b := range eBytes {
			e = e<<8 | int(b)
		}
		return &rsa.PublicKey{N: new(big.Int).SetBytes(n), E: e}, nil
	case "EC":
		if j.Curve != "P-256" {
			return nil, errors.New("only P-256 EC keys are supported")
		}
		x, err := decode(j.X)
		if err != nil {
			return nil, err
		}
		y, err := decode(j.Y)
		if err != nil {
			return nil, err
		}
		if len(x) != 32 || len(y) != 32 {
			return nil, errors.New("invalid P-256 key coordinates")
		}
		encoded := make([]byte, 1+len(x)+len(y))
		encoded[0] = 4
		copy(encoded[1:], x)
		copy(encoded[1+len(x):], y)
		return ecdsa.ParseUncompressedPublicKey(elliptic.P256(), encoded)
	case "OKP":
		if j.Curve != "Ed25519" {
			return nil, errors.New("only Ed25519 OKP keys are supported")
		}
		x, err := decode(j.X)
		if err != nil || len(x) != ed25519.PublicKeySize {
			return nil, errors.New("invalid Ed25519 key")
		}
		return ed25519.PublicKey(x), nil
	default:
		return nil, fmt.Errorf("unsupported key type %q", j.KeyType)
	}
}

func verifyJWTSignature(algorithm string, key crypto.PublicKey, input, signature []byte) bool {
	digest := sha256.Sum256(input)
	switch algorithm {
	case "RS256":
		public, ok := key.(*rsa.PublicKey)
		return ok && rsa.VerifyPKCS1v15(public, crypto.SHA256, digest[:], signature) == nil
	case "ES256":
		public, ok := key.(*ecdsa.PublicKey)
		return ok && len(signature) == 64 && ecdsa.Verify(public, digest[:], new(big.Int).SetBytes(signature[:32]), new(big.Int).SetBytes(signature[32:]))
	case "EdDSA":
		public, ok := key.(ed25519.PublicKey)
		return ok && ed25519.Verify(public, input, signature)
	}
	return false
}

func audienceContains(raw json.RawMessage, expected string) bool {
	var audiences []string
	if err := json.Unmarshal(raw, &audiences); err == nil {
		for _, audience := range audiences {
			if audience == expected {
				return true
			}
		}
		return false
	}
	var audience string
	return json.Unmarshal(raw, &audience) == nil && audience == expected
}
