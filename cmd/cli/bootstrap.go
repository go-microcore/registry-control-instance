// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package cli

import (
	"os"

	"github.com/spf13/cobra"
	"go.microcore.dev/registry-control-instance/internal/app/bootstrap/exec"
	"go.microcore.dev/registry-control-instance/internal/app/bootstrap/gen"
)

func newBootstrapCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "bootstrap",
		Short: "Run bootstrap",
	}

	cmd.AddCommand(
		newBootstrapGenCmd(),
		newBootstrapExecCmd(),
	)

	return cmd
}

func newBootstrapGenCmd() *cobra.Command {
	return newCmd(
		"gen",
		"Run bootstrap gen",
		gen.Init,
		&gen.Options{
			Output: &gen.OutputOptions{
				JSON:       false,
				JSONPretty: false,
				Quiet:      false,
				JwtKey:     "",
				Stdout:     os.Stdout,
			},
		},
		bootstrapGenFlagConfig,
	)
}

func newBootstrapExecCmd() *cobra.Command {
	return newCmd(
		"exec",
		"Run bootstrap exec",
		exec.Init,
		&exec.Options{
			Output: &exec.OutputOptions{
				JSON:       false,
				JSONPretty: false,
				Quiet:      false,
				JwtToken:   "",
				Stdout:     os.Stdout,
			},
		},
		bootstrapExecFlagConfig,
	)
}

func bootstrapGenFlagConfig(cmd *cobra.Command, options *gen.Options) {
	cmd.Flags().BoolVarP(
		&options.Output.JSON,
		"json",
		"j",
		false,
		"output in JSON format to stdout, suppressing all non-JSON output "+
			"(overrides --quiet, --jwt-key-output)",
	)

	cmd.Flags().BoolVarP(
		&options.Output.JSONPretty,
		"json-pretty",
		"p",
		false,
		"output in JSON format to stdout with pretty printing (only applies if --json is set)",
	)

	cmd.Flags().BoolVarP(
		&options.Output.Quiet,
		"quiet",
		"q",
		false,
		"suppress security warning and output only the keys value",
	)

	cmd.Flags().StringVar(
		&options.Output.JwtKey,
		"jwt-key-output",
		"stdout",
		"where to output the jwt key: use 'stdout' or 'file:/path/to/file.txt'")

	cmd.MarkFlagsMutuallyExclusive("json", "quiet")
	cmd.MarkFlagsMutuallyExclusive("json", "jwt-key-output")
}

func bootstrapExecFlagConfig(cmd *cobra.Command, options *exec.Options) {
	cmd.Flags().BoolVarP(
		&options.Output.JSON,
		"json",
		"j",
		false,
		"output in JSON format to stdout, suppressing all non-JSON output "+
			"(overrides --quiet, --jwt-token-output)",
	)

	cmd.Flags().BoolVarP(
		&options.Output.JSONPretty,
		"json-pretty",
		"p",
		false,
		"output in JSON format to stdout with pretty printing (only applies if --json is set)",
	)

	cmd.Flags().BoolVarP(
		&options.Output.Quiet,
		"quiet",
		"q",
		false,
		"suppress security warning and output only the keys value",
	)

	cmd.Flags().StringVar(
		&options.Output.JwtToken,
		"jwt-token-output",
		"stdout",
		"where to output the jwt token: use 'stdout' or 'file:/path/to/file.txt'")

	cmd.MarkFlagsMutuallyExclusive("json", "quiet")
	cmd.MarkFlagsMutuallyExclusive("json", "jwt-token-output")
}
