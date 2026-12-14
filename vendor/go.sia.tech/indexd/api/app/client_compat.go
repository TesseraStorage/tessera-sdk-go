package app

import (
	"time"

	"go.sia.tech/core/types"
	"go.sia.tech/indexd/api/appclient"
)

// The application HTTP client and the request/response types it shares with the
// server moved to go.sia.tech/indexd/api/appclient so that API consumers do not
// link the server handlers, the accounts package or the contracts package.
// These aliases keep the app package's existing API and tests working.

const (
	applicationJSON        = appclient.ApplicationJSON
	applicationOctetStream = appclient.ApplicationOctetStream

	queryParamCredential = appclient.QueryParamCredential
	queryParamSignature  = appclient.QueryParamSignature
	queryParamValidUntil = appclient.QueryParamValidUntil
)

type (
	// Client is an HTTP client for the application API of the indexer.
	Client = appclient.Client
	// ClientOption is a function that applies an option to the application
	// API client.
	ClientOption = appclient.ClientOption
	// HTTPError is returned by the client when the server responds with a
	// non-2xx status code.
	HTTPError = appclient.HTTPError
	// RequestAppConnectionOption configures an application connection request.
	RequestAppConnectionOption = appclient.RequestAppConnectionOption

	// Info describes an application requesting a connection.
	Info = appclient.Info
	// RegisterAppRequest is the request body for registering a new application.
	RegisterAppRequest = appclient.RegisterAppRequest
	// AuthConnectStatusResponse is the response body for checking the status
	// of an application connection request.
	AuthConnectStatusResponse = appclient.AuthConnectStatusResponse
	// RegisterAppResponse is the response body for registering a new
	// application.
	RegisterAppResponse = appclient.RegisterAppResponse
	// AccountResponse is the response body for the [GET] /account endpoint.
	AccountResponse = appclient.AccountResponse
	// RegisterAppKeyRequest is the request body for registering an application
	// key after the user approves the connection request.
	RegisterAppKeyRequest = appclient.RegisterAppKeyRequest
	// ApproveAppRequest is the request body for approving or rejecting an
	// application connection request.
	ApproveAppRequest = appclient.ApproveAppRequest
	// SharedHost is a usable host paired with an account token.
	SharedHost = appclient.SharedHost
)

var (
	// NewClient creates a new client for the application API.
	NewClient = appclient.NewClient
	// WithValidity sets the validity period for signed URLs.
	WithValidity = appclient.WithValidity
	// WithPreAuthorizedKey authorizes a connection request without
	// interactive approval.
	WithPreAuthorizedKey = appclient.WithPreAuthorizedKey

	// ErrUserRejected is returned when a user rejects an application
	// connection request.
	ErrUserRejected = appclient.ErrUserRejected

	// doRequest is the client's request helper, retained for tests.
	doRequest = appclient.DoRequest

	// sign signs a request with the appropriate headers, retained for tests.
	sign = appclient.Sign
)

func requestHash(method string, hostname, path string, validUntil time.Time, body []byte) types.Hash256 {
	return appclient.RequestHash(method, hostname, path, validUntil, body)
}

func preAuthorizationHash(ephemeralKey types.PublicKey, request RegisterAppRequest) types.Hash256 {
	return appclient.PreAuthorizationHash(ephemeralKey, request)
}

func registerAppKeyHash(ephemeralKey types.PublicKey, requestID string) types.Hash256 {
	return appclient.RegisterAppKeyHash(ephemeralKey, requestID)
}
