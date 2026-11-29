// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package exec

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"text/template"
	"time"

	"github.com/golang-jwt/jwt/v5"
	authinterceptoradapterv1 "go.microcore.dev/registry-control-instance/internal/adapter/inbound/grpc/interceptor/register/auth/v1"
	"go.microcore.dev/runtime/shutdown"
	"golang.org/x/term"
)

const (
	outputFileDirPerm = 0o755
	outputFilePerm    = 0o600
)

// ErrInvalidFlagValue is returned when a CLI flag has an invalid value.
var ErrInvalidFlagValue = errors.New("invalid flag value")

type (
	// Bootstrap represents a bootstrap application.
	Bootstrap struct {
		Options *Options
		Config  *Config
		Logger  *slog.Logger
		// Templates
		keyTpl             *template.Template
		securityWarningTpl *template.Template
	}

	// Options defines bootstrap primary options.
	Options struct {
		Output *OutputOptions
	}

	// OutputOptions configures output behavior for keys.
	OutputOptions struct {
		JSON       bool
		JSONPretty bool
		Quiet      bool
		JwtToken   string
		Stdout     io.Writer
	}

	// OutputConfig holds writers for various sensitive keys.
	OutputConfig struct {
		JwtTokenWriter io.Writer
	}

	// OutputData contains generated sensitive key values.
	OutputData struct {
		JwtToken string `json:"jwtToken"`
	}

	// OutputFlagWriterConfig holds configuration for key output destination.
	OutputFlagWriterConfig struct {
		Output string
		Field  string
		Flag   string
	}

	keyData struct {
		Sep         string
		Name        string
		Description string
		Value       string
	}

	securityWarningData struct {
		Sep string
	}
)

// Run executes the bootstrap application.
func (b *Bootstrap) Run(ctx context.Context) error {
	// Set key tpl
	b.SetKeyTpl()

	// Set securityWarningTpl
	b.SetSecurityWarningTpl()

	// Output config
	outputConfig, err := b.OutputConfig(ctx)
	if err != nil {
		return fmt.Errorf("output config: %w", err)
	}

	// Gen jwt token
	jwtToken, err := b.genToken()
	if err != nil {
		return fmt.Errorf("gen jwt token: %w", err)
	}

	// Output
	if err := b.Output(
		outputConfig,
		&OutputData{
			JwtToken: jwtToken,
		},
	); err != nil {
		return fmt.Errorf("output: %w", err)
	}

	b.Logger.InfoContext(ctx, "bootstrap completed")

	return nil
}

// OutputConfig prepares writers for each key based on output options.
func (b *Bootstrap) OutputConfig(ctx context.Context) (*OutputConfig, error) {
	config := &OutputConfig{
		JwtTokenWriter: nil,
	}

	if b.Options.Output.JSON {
		b.Logger.InfoContext(ctx, "outputting in JSON format to stdout")
		return config, nil
	}

	var err error

	// jwt token
	if config.JwtTokenWriter, err = b.OutputFlagWriter(
		ctx,
		&OutputFlagWriterConfig{
			Output: b.Options.Output.JwtToken,
			Field:  "jwt token",
			Flag:   "jwt-token-output",
		},
	); err != nil {
		return nil, fmt.Errorf("jwt token writer : %w", err)
	}

	return config, nil
}

// OutputFlagWriter returns an [io.Writer] for a key, either stdout or file.
func (b *Bootstrap) OutputFlagWriter(
	ctx context.Context,
	config *OutputFlagWriterConfig,
) (io.Writer, error) {
	switch {
	case config.Output == "" || config.Output == "stdout":
		b.Logger.InfoContext(
			ctx,
			config.Field,
			slog.String("output", "stdout"),
			slog.Bool("quiet", b.Options.Output.Quiet),
		)

		return b.Options.Output.Stdout, nil

	case strings.HasPrefix(config.Output, "file:"):
		return b.openOutputFile(ctx, config)
	default:
		return nil, fmt.Errorf("%w: --%s=%s", ErrInvalidFlagValue, config.Flag, config.Output)
	}
}

// Output writes keys to the configured writers or JSON output.
func (b *Bootstrap) Output(config *OutputConfig, data *OutputData) error {
	switch {
	case b.Options.Output.JSON:
		return b.outputJSONHandler(data)
	case b.Options.Output.Quiet:
		return b.outputQuietHandler(config, data)
	default:
		return b.outputDefaultHandler(config, data)
	}
}

// OutputQuietWrite prints a value quietly to the given writer.
func (b *Bootstrap) OutputQuietWrite(w io.Writer, s string) error {
	fn := fmt.Fprintln
	if w != b.Options.Output.Stdout {
		fn = fmt.Fprint
	}

	if _, err := fn(w, s); err != nil {
		return fmt.Errorf("exec: %w", err)
	}

	return nil
}

// SetKeyTpl initializes the template used to render key output
// with name, description, value, and separator formatting.
func (b *Bootstrap) SetKeyTpl() {
	b.keyTpl = template.Must(template.New("keyOutput").Parse(`{{.Sep}}
{{.Name}}

{{.Description}}

{{.Value}}
{{.Sep}}`))
}

// SetSecurityWarningTpl initializes the template used to display
// a one-time security warning for sensitive output.
func (b *Bootstrap) SetSecurityWarningTpl() {
	b.securityWarningTpl = template.Must(template.New("securityWarningOutput").Parse(
		`{{.Sep}}
SECURITY WARNING!

The following output contains highly sensitive information intended for the operator only. ` +
			`This data is displayed ONCE and must be stored securely. Do NOT share it, commit it to ` +
			`version control, or expose it in logs, CI systems, or monitoring tools.
{{.Sep}}`,
	))
}

func (b *Bootstrap) outputJSONHandler(data *OutputData) error {
	if err := b.outputJSON(data); err != nil {
		return fmt.Errorf("output json: %w", err)
	}

	return nil
}

func (b *Bootstrap) outputQuietHandler(config *OutputConfig, data *OutputData) error {
	if err := b.outputQuietPrint(config, data); err != nil {
		return fmt.Errorf("output quiet print: %w", err)
	}

	return nil
}

func (b *Bootstrap) outputDefaultHandler(config *OutputConfig, data *OutputData) error {
	if err := b.outputSecurityWarning(); err != nil {
		return fmt.Errorf("output security warning: %w", err)
	}

	if err := b.outputPrint(config, data); err != nil {
		return fmt.Errorf("output print: %w", err)
	}

	return nil
}

func (b *Bootstrap) outputJSON(data *OutputData) error {
	enc := json.NewEncoder(b.Options.Output.Stdout)
	if b.Options.Output.JSONPretty {
		enc.SetIndent("", "  ")
	}

	if err := enc.Encode(data); err != nil {
		return fmt.Errorf("marshal output data: %w", err)
	}

	return nil
}

func (b *Bootstrap) outputQuietPrint(config *OutputConfig, data *OutputData) error {
	if err := b.OutputQuietWrite(config.JwtTokenWriter, data.JwtToken); err != nil {
		return fmt.Errorf("output quiet print: jwt token: %w", err)
	}

	return nil
}

func (b *Bootstrap) outputPrint(config *OutputConfig, data *OutputData) error {
	if err := b.outputKey(
		config.JwtTokenWriter,
		"REGISTRY_SERVICE_TOKEN",
		"Token used to authenticate the service when registering with the Microcore Registry Service.",
		data.JwtToken,
	); err != nil {
		return fmt.Errorf("output key: jwt token: %w", err)
	}

	return nil
}

func (b *Bootstrap) outputSecurityWarning() error {
	if err := b.securityWarningTpl.Execute(
		b.Options.Output.Stdout,
		securityWarningData{
			Sep: getSep(),
		},
	); err != nil {
		return fmt.Errorf("template execute: %w", err)
	}

	return nil
}

func (b *Bootstrap) openOutputFile(
	ctx context.Context,
	config *OutputFlagWriterConfig,
) (io.Writer, error) {
	path := strings.TrimPrefix(config.Output, "file:")
	dir := filepath.Dir(path)

	if err := os.MkdirAll(dir, outputFileDirPerm); err != nil {
		return nil, fmt.Errorf("create output directory: %w", err)
	}

	f, err := os.OpenFile(
		filepath.Clean(path),
		os.O_CREATE|os.O_WRONLY|os.O_TRUNC,
		outputFilePerm,
	)
	if err != nil {
		return nil, fmt.Errorf("create output file: %w", err)
	}

	if err := shutdown.AddHandler(func(ctx context.Context, _ int) error {
		errCh := make(chan error, 1)

		go func() { errCh <- f.Close() }()

		select {
		case <-ctx.Done():
			return ctx.Err()
		case e := <-errCh:
			return e
		}
	}); err != nil {
		return nil, fmt.Errorf("add shutdown handler: %w", err)
	}

	b.Logger.InfoContext(
		ctx,
		config.Field,
		slog.String("output", "file"),
		slog.String("path", path),
		slog.Bool("quiet", b.Options.Output.Quiet),
	)

	return f, nil
}

func (b *Bootstrap) outputKey(writer io.Writer, name, description, value string) error {
	if err := b.keyTpl.Execute(
		writer,
		keyData{
			Sep:         getSep(),
			Name:        name,
			Description: description,
			Value:       value,
		},
	); err != nil {
		return fmt.Errorf("template execute: %w", err)
	}

	return nil
}

// genToken generates jwt token.
func (b *Bootstrap) genToken() (string, error) {
	token := jwt.NewWithClaims(
		jwt.SigningMethodHS512,
		jwt.MapClaims{
			"iss": authinterceptoradapterv1.JWTIssuer,
			"aud": authinterceptoradapterv1.JWTTokenAudience,
			"iat": time.Now().Unix(),
		},
	)

	signed, err := token.SignedString(b.Config.AuthJWTKey)
	if err != nil {
		return "", fmt.Errorf("sign token: %w", err)
	}

	return signed, nil
}

// getSep returns the string separator.
func getSep() string {
	return strings.Repeat("-", termWidth())
}

// termWidth returns the terminal width or defaults to 80 columns.
func termWidth() int {
	defaultWidth := 80

	fd := os.Stderr.Fd()
	if uint64(fd) > uint64(^uint(0)>>1) {
		return defaultWidth
	}

	width, _, err := term.GetSize(int(fd))
	if err != nil || width <= 0 {
		width = defaultWidth
	}

	return width
}
