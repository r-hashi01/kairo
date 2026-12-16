package kairo

import "github.com/r-hashi01/kairo/internal/inputdigest"

// The input digest (ADR 0099, decisions 3 and 6) is derived as kairod
// derives it (ADR 0102): the rules are inputdigest's. These are its names
// here.

const (
	inputInvalidJSON       = inputdigest.InvalidJSON
	inputDuplicateKey      = inputdigest.DuplicateKey
	inputLoneSurrogate     = inputdigest.LoneSurrogate
	inputExponentTooLarge  = inputdigest.ExponentOutOfRange
	inputRequestNotUnicode = inputdigest.RequestNotUnicode

	maxInputExponent = inputdigest.MaxExponent
)

// inputError is why an input has no digest.
type inputError = inputdigest.Error

var (
	inputDigest    = inputdigest.Digest
	checkRequest   = inputdigest.CheckRequest
	digestOf       = inputdigest.Of
	canonicalInput = inputdigest.Canonical
)
