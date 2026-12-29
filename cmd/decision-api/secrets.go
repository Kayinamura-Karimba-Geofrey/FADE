package main

import (
	"errors"
	"fmt"
	"strings"
)

const minJWTSecretLen = 32

// checkSecrets rejects missing, published or weak secrets at startup.
func checkSecrets(jwtSecret, pseudonymKey, bootstrapPassword string) error {
	var errs []error
	if placeholder(jwtSecret) || len(jwtSecret) < minJWTSecretLen {
		errs = append(errs, fmt.Errorf("JWT_SECRET must be a private value of at least %d characters", minJWTSecretLen))
	}
	if placeholder(pseudonymKey) {
		errs = append(errs, errors.New("FADE_PSEUDONYM_KEY still has its example value"))
	}
	if placeholder(bootstrapPassword) {
		errs = append(errs, errors.New("BOOTSTRAP_ADMIN_PASSWORD still has its example value"))
	}
	return errors.Join(errs...)
}

func placeholder(v string) bool { return strings.HasPrefix(v, "change-me") }
