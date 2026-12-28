package nntp

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"syscall"

	"github.com/sirrobot01/decypharr/internal/nntp/yenc"
)

// Error types for NNTP operations
type ErrorType int

const (
	ErrorTypeUnknown ErrorType = iota
	ErrorTypeConnection
	ErrorTypeAuthentication
	ErrorTypeTimeout
	ErrorTypeArticleNotFound
	ErrorTypeGroupNotFound
	ErrorTypePermissionDenied
	ErrorTypeServerBusy
	ErrorTypeInvalidCommand
	ErrorTypeProtocol
	ErrorTypeYencDecode
	ErrorTypeNoAvailableConnection
	// ErrorTypeShortBody: the provider served the article, but it decoded to
	// fewer bytes than the segment map promises.
	ErrorTypeShortBody
	// ErrorTypeLocalWrite: the caller's writer refused bytes the provider had
	// delivered, for example because the disk is full. It says nothing about the
	// article or the provider.
	ErrorTypeLocalWrite
)

// Error represents an NNTP-specific error
type Error struct {
	Type    ErrorType
	Code    int    // NNTP response code
	Message string // Error message
	Err     error  // Underlying error
}

func (e *Error) Error() string {
	if e.Err != nil {
		return fmt.Sprintf("NNTP %s (code %d): %s - %v", e.Type.String(), e.Code, e.Message, e.Err)
	}
	return fmt.Sprintf("NNTP %s (code %d): %s", e.Type.String(), e.Code, e.Message)
}

func (e *Error) Unwrap() error {
	return e.Err
}

func (e *Error) Is(target error) bool {
	var t *Error
	if errors.As(target, &t) {
		return e.Type == t.Type
	}
	return false
}

// IsRetryable returns true if the error might be resolved by retrying
func (e *Error) IsRetryable() bool {
	switch e.Type {
	case ErrorTypeConnection, ErrorTypeTimeout, ErrorTypeServerBusy, ErrorTypeLocalWrite:
		return true
	case ErrorTypeArticleNotFound, ErrorTypeGroupNotFound, ErrorTypePermissionDenied, ErrorTypeAuthentication:
		return false
	default:
		return false
	}
}

// ShouldStopParsing returns true if this error should stop the entire parsing process
func (e *Error) ShouldStopParsing() bool {
	switch e.Type {
	case ErrorTypeAuthentication, ErrorTypePermissionDenied:
		return true // Critical auth issues
	case ErrorTypeConnection:
		return false // Can continue with other connections
	case ErrorTypeArticleNotFound:
		return false // Can continue searching for other articles
	case ErrorTypeServerBusy:
		return false // Temporary issue
	default:
		return false
	}
}

func (et ErrorType) String() string {
	switch et {
	case ErrorTypeConnection:
		return "CONNECTION"
	case ErrorTypeAuthentication:
		return "AUTHENTICATION"
	case ErrorTypeTimeout:
		return "TIMEOUT"
	case ErrorTypeArticleNotFound:
		return "ARTICLE_NOT_FOUND"
	case ErrorTypeGroupNotFound:
		return "GROUP_NOT_FOUND"
	case ErrorTypePermissionDenied:
		return "PERMISSION_DENIED"
	case ErrorTypeServerBusy:
		return "SERVER_BUSY"
	case ErrorTypeInvalidCommand:
		return "INVALID_COMMAND"
	case ErrorTypeProtocol:
		return "PROTOCOL"
	case ErrorTypeYencDecode:
		return "YENC_DECODE"
	case ErrorTypeNoAvailableConnection:
		return "NO_AVAILABLE_CONNECTION"
	case ErrorTypeShortBody:
		return "SHORT_BODY"
	case ErrorTypeLocalWrite:
		return "LOCAL_WRITE"
	default:
		return "UNKNOWN"
	}
}

// Helper functions to create specific errors
func NewConnectionError(err error) *Error {
	return &Error{
		Type:    ErrorTypeConnection,
		Message: "connection failed",
		Err:     err,
	}
}

func NewTimeoutError(err error) *Error {
	return &Error{
		Type:    ErrorTypeTimeout,
		Message: "operation timed out",
		Err:     err,
	}
}

func NewProtocolError(code int, message string) *Error {
	return &Error{
		Type:    ErrorTypeProtocol,
		Code:    code,
		Message: message,
	}
}

func NewYencDecodeError(err error) *Error {
	return &Error{
		Type:    ErrorTypeYencDecode,
		Message: "yEnc decode failed",
		Err:     err,
	}
}

// NewNoAvailableConnectionError classifies acquire-layer failures: no provider
// connection could be obtained at all (every pool excluded, saturated, or
// failing to dial). These are pure infrastructure failures — they carry no
// verdict whatsoever about any article's existence on the providers.
func NewNoAvailableConnectionError(message string, err error) *Error {
	return &Error{
		Type:    ErrorTypeNoAvailableConnection,
		Message: message,
		Err:     err,
	}
}

// NewShortBodyError reports an article that decoded to fewer bytes than the
// segment map promises. The provider HAS the article, so this is never a
// content-missing verdict: failover asks the remaining providers for a complete
// copy, and if none delivers one the outcome is indeterminate.
func NewShortBodyError(got, want int64) *Error {
	return &Error{
		Type:    ErrorTypeShortBody,
		Message: fmt.Sprintf("article body is short after decoding: got %d bytes, expected %d", got, want),
	}
}

// writerError tags an error of the destination of a body copy, which the copy
// loop alone can tell from one of the source. Untagged, a full disk looks like a
// decode failure, and a closed cache like a broken connection.
type writerError struct{ err error }

func (e *writerError) Error() string { return e.err.Error() }
func (e *writerError) Unwrap() error { return e.err }

func classifyTransferError(message string, err error) *Error {
	var local *writerError
	if errors.As(err, &local) {
		return &Error{Type: ErrorTypeLocalWrite, Message: "storing the article body failed", Err: local.err}
	}
	wrapped := fmt.Errorf("%s: %w", message, err)
	switch {
	case isTimeoutLike(err):
		return NewTimeoutError(wrapped)
	case isConnectionLike(err):
		return NewConnectionError(wrapped)
	default:
		return NewYencDecodeError(wrapped)
	}
}

func isTimeoutLike(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, os.ErrDeadlineExceeded) {
		return true
	}
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}

func isConnectionLike(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, io.ErrClosedPipe) ||
		errors.Is(err, net.ErrClosed) ||
		errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, syscall.ECONNABORTED) ||
		errors.Is(err, syscall.EPIPE) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "connection reset") ||
		strings.Contains(msg, "broken pipe") ||
		strings.Contains(msg, "use of closed network connection") ||
		strings.Contains(msg, "unexpected eof")
}

// classifyNNTPError classifies an NNTP response code into an error type
func classifyNNTPError(code int, message string) *Error {
	switch {
	case code == 430 || code == 423:
		return &Error{Type: ErrorTypeArticleNotFound, Code: code, Message: message}
	case code == 411:
		return &Error{Type: ErrorTypeGroupNotFound, Code: code, Message: message}
	case code == 502:
		return &Error{Type: ErrorTypePermissionDenied, Code: code, Message: message}
	case code == 503:
		// 503 = "Service temporarily unavailable" — transient, not a permission failure
		return &Error{Type: ErrorTypeServerBusy, Code: code, Message: message}
	case code == 481 || code == 482:
		return &Error{Type: ErrorTypeAuthentication, Code: code, Message: message}
	case code == 400:
		return &Error{Type: ErrorTypeServerBusy, Code: code, Message: message}
	case code == 500 || code == 501:
		return &Error{Type: ErrorTypeInvalidCommand, Code: code, Message: message}
	case code >= 400:
		return &Error{Type: ErrorTypeProtocol, Code: code, Message: message}
	default:
		return &Error{Type: ErrorTypeUnknown, Code: code, Message: message}
	}
}

// connPoolableAfterError reports whether a connection whose operation failed
// with err is known to sit at a protocol boundary and may safely return to the
// pool. Status-line rejections (430 article-not-found, auth, protocol errors)
// consume the full response line, leaving the connection aligned for its next
// command. Connection/timeout/server-busy errors only reach the terminal
// failure path after the failing connection was already released and replaced
// by a fresh, unused one, so those are poolable too.
//
// Everything else — yEnc decode failures, mid-body cache-write errors
// (ErrorTypeLocalWrite), and unclassified errors — may leave unread BODY bytes
// buffered on the wire. Pooling such a connection would hand the next borrower
// leftover article data in place of a status line, corrupting framing and
// cascading misclassified errors, so the safe default is to close it.
func connPoolableAfterError(err error) bool {
	var nntpErr *Error
	if !errors.As(err, &nntpErr) {
		return false
	}
	switch nntpErr.Type {
	case ErrorTypeArticleNotFound,
		ErrorTypeGroupNotFound,
		ErrorTypePermissionDenied,
		ErrorTypeAuthentication,
		ErrorTypeInvalidCommand,
		ErrorTypeProtocol,
		ErrorTypeServerBusy,
		ErrorTypeTimeout,
		ErrorTypeConnection:
		return true
	default:
		return false
	}
}

// IsArticleNotFoundError reports whether err carries a genuine provider
// verdict that the article does not exist (430/423). This is the only error
// class that may be treated as "content is missing"; everything else is either
// an infrastructure failure or unclassified.
func IsArticleNotFoundError(err error) bool {
	var nntpErr *Error
	if errors.As(err, &nntpErr) {
		return nntpErr.Type == ErrorTypeArticleNotFound
	}
	return false
}

// IsArticlePayloadMissingError reports whether err is the one yEnc decode
// failure that proves the article carries NO binary payload: the decoder
// reached the end of the article without ever finding a "=ybegin" header
// (rapidyenc's exported sentinel, see yenc.ErrNoBinaryData).
//
// The provider answered the BODY command with a 222, so the message id exists —
// it is a stub with no content. That is a definitive verdict about the content,
// exactly like a 430, and must be distinguished from every OTHER yEnc failure
// (truncation, missing "=yend" trailer, size or CRC mismatch), which are
// corruption/transport symptoms that another attempt or another provider can
// still resolve and must therefore stay transient.
func IsArticlePayloadMissingError(err error) bool {
	if err == nil {
		return false
	}
	var nntpErr *Error
	if !errors.As(err, &nntpErr) || nntpErr.Type != ErrorTypeYencDecode {
		return false
	}
	return yenc.IsNoBinaryData(nntpErr)
}

// IsContentMissingError reports whether err carries a definitive provider
// verdict that the content is gone: either the article does not exist
// (430/423) or it exists but decodes to no payload at all. Callers use it to
// decide that a file is permanently dead; every other failure class is an
// infrastructure or corruption symptom and must stay retryable.
func IsContentMissingError(err error) bool {
	return IsArticleNotFoundError(err) || IsArticlePayloadMissingError(err)
}

// IsInfrastructureError reports whether err represents a failure of the NNTP
// substrate itself — connectivity, timeouts, busy servers, authentication or
// permission rejections, or the inability to acquire any provider connection —
// or of our own storage for what it delivered (ErrorTypeLocalWrite), rather than
// a verdict about a specific article. Article-not-found (430/423) deliberately
// returns false: that is the genuine "content is missing" verdict and must never
// be conflated with a collapsed substrate.
func IsInfrastructureError(err error) bool {
	var nntpErr *Error
	if !errors.As(err, &nntpErr) {
		return false
	}
	switch nntpErr.Type {
	case ErrorTypeConnection,
		ErrorTypeTimeout,
		ErrorTypeServerBusy,
		ErrorTypeAuthentication,
		ErrorTypePermissionDenied,
		ErrorTypeNoAvailableConnection,
		ErrorTypeLocalWrite:
		return true
	default:
		return false
	}
}

// IsYencDecodeError reports whether the provider served the article but its
// body did not decode. That includes a body without any payload.
func IsYencDecodeError(err error) bool {
	var nntpErr *Error
	return errors.As(err, &nntpErr) && nntpErr.Type == ErrorTypeYencDecode
}

// IsLocalWriteError reports whether storing an article failed on our side. The
// provider delivered it, so neither the provider nor the article is to blame.
func IsLocalWriteError(err error) bool {
	var nntpErr *Error
	return errors.As(err, &nntpErr) && nntpErr.Type == ErrorTypeLocalWrite
}

func IsAuthenticationError(err error) bool {
	var nntpErr *Error
	if errors.As(err, &nntpErr) {
		return nntpErr.Type == ErrorTypeAuthentication
	}
	return false
}

func IsRetryableError(err error) bool {
	var nntpErr *Error
	if errors.As(err, &nntpErr) {
		return nntpErr.IsRetryable()
	}
	return false
}

// ProviderReply is one provider's answer about one article.
type ProviderReply struct {
	Host string `json:"host"`
	// Code is the NNTP status code, 0 when the provider never sent one.
	Code int `json:"code,omitempty"`
	// Class names the outcome: article_not_found, no_payload, short_body,
	// timeout, connection, permission_denied, ... or not_asked.
	Class string `json:"class"`
	Error string `json:"error,omitempty"`
}

// providerReplyNotAsked marks a provider no request reached: it could not be
// acquired, or it shares a backbone with one that already answered.
const providerReplyNotAsked = "not_asked"

func newProviderReply(host string, err error) ProviderReply {
	reply := ProviderReply{Host: host, Class: "unknown"}
	if err != nil {
		reply.Error = err.Error()
	}
	var nntpErr *Error
	switch {
	case IsArticlePayloadMissingError(err):
		reply.Class = "no_payload"
	case errors.As(err, &nntpErr):
		reply.Code = nntpErr.Code
		reply.Class = strings.ToLower(nntpErr.Type.String())
	case errors.Is(err, context.Canceled):
		reply.Class = "canceled"
	case isTimeoutLike(err):
		reply.Class = "timeout"
	}
	return reply
}

// appendProviderReply records err as host's answer. A retry that got the same
// answer again adds nothing to the audit, so it is folded into the first.
func appendProviderReply(replies []ProviderReply, host string, err error) []ProviderReply {
	reply := newProviderReply(host, err)
	for _, seen := range replies {
		if seen.Host == reply.Host && seen.Class == reply.Class && seen.Code == reply.Code {
			return replies
		}
	}
	return append(replies, reply)
}

// providerRepliesError carries the per-provider answers behind err without
// changing its text or its classification.
type providerRepliesError struct {
	err     error
	replies []ProviderReply
}

func (e *providerRepliesError) Error() string { return e.err.Error() }
func (e *providerRepliesError) Unwrap() error { return e.err }

// WithProviderReplies attaches the per-provider answers behind err so whoever
// acts on the verdict can log them. See ProviderReplies.
func WithProviderReplies(err error, replies []ProviderReply) error {
	if err == nil || len(replies) == 0 {
		return err
	}
	return &providerRepliesError{err: err, replies: replies}
}

// ProviderReplies returns what each provider answered for the article that
// decided err, or nil when err did not come from an all-provider failover.
func ProviderReplies(err error) []ProviderReply {
	var carrier *providerRepliesError
	if errors.As(err, &carrier) {
		return carrier.replies
	}
	return nil
}

// articleError names the article err is about without changing its text or its
// classification.
type articleError struct {
	err       error
	messageID string
}

func (e *articleError) Error() string { return e.err.Error() }
func (e *articleError) Unwrap() error { return e.err }

// WithArticle attaches the message ID of the article whose request ended in err,
// so whoever records the verdict knows which one it was. See FailedArticle.
func WithArticle(err error, messageID string) error {
	if err == nil || messageID == "" {
		return err
	}
	return &articleError{err: err, messageID: messageID}
}

// FailedArticle returns the message ID of the article err is about, or "" when
// err does not name one.
func FailedArticle(err error) string {
	var carrier *articleError
	if errors.As(err, &carrier) {
		return carrier.messageID
	}
	return ""
}

// FormatProviderReplies renders replies as "host: 430 article_not_found, ...".
func FormatProviderReplies(replies []ProviderReply) string {
	var b strings.Builder
	for i, reply := range replies {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(reply.Host)
		b.WriteString(": ")
		if reply.Code != 0 {
			fmt.Fprintf(&b, "%d ", reply.Code)
		}
		b.WriteString(reply.Class)
	}
	return b.String()
}
