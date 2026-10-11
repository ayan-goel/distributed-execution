package cli

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"

	"dispatch.local/dispatch/internal/client"
)

func removeDataset(ctx context.Context, args []string, getenv func(string) string, out io.Writer) error {
	if len(args) < 3 {
		return errors.New(usage)
	}
	flags := flag.NewFlagSet("dataset remove", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	asJSON := flags.Bool("json", false, "emit removal and cleanup status")
	if err := flags.Parse(args[3:]); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("dataset remove requires one dataset ID")
	}
	c, err := client.New(getenv("DISPATCH_URL"), getenv("DISPATCH_TOKEN"), getenv("DISPATCH_DEV_INSECURE") == "1", nil)
	if err != nil {
		return err
	}
	result, err := c.RemoveDataset(ctx, args[2])
	if err != nil {
		return err
	}
	if *asJSON {
		return json.NewEncoder(out).Encode(result)
	}
	status := "cleanup pending"
	if result.DeletedAt != nil {
		status = "bytes deleted"
	}
	_, err = fmt.Fprintf(out, "%s %q removed; %s\n", result.DatasetID, result.Name, status)
	return err
}
