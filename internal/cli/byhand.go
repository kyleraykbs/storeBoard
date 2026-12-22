package cli

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"

	"codeberg.org/kyleraykbs/storeboard/internal/config"
)

// byHandCmd adds or removes a machine, group or store on this machine, or
// chooses the group people's own stores sync in (root only).
func byHandCmd(ctx context.Context, configPath, kind string, args []string, stdout, stderr io.Writer) error {
	usage := map[string]string{
		config.KindMachine: "machine add <name> [ENDPOINT...] | machine remove <name>",
		config.KindGroup:   "group add <name> --machines A,B [--holders A] | group remove <name>",
		config.KindStore:   "store add <name> --group G [--sync local|stream] [--holders A] [--symlink PATH] | store remove <name>",
		config.KindPeople:  "people <group>|off",
	}[kind]
	jsonOut, pos, values, err := splitFlags(args, usage, []string{"--machines", "--holders", "--group", "--sync", "--symlink"}, stderr)
	if err != nil {
		return err
	}
	bad := func() error {
		fmt.Fprintf(stderr, "storeboard: usage: storeboard %s [--json]\n", usage)
		return ErrHandled
	}
	body := map[string]any{"kind": kind}
	verb := "added"
	if kind == config.KindPeople {
		if len(pos) != 1 {
			return bad()
		}
		body["name"] = pos[0]
		if pos[0] == "off" {
			body["name"], body["remove"] = "", true
		}
	} else {
		if len(pos) < 2 || (pos[0] != "add" && pos[0] != "remove") || (kind != config.KindMachine || pos[0] == "remove") && len(pos) != 2 {
			return bad()
		}
		body["name"] = pos[1]
		if pos[0] == "remove" {
			body["remove"], verb = true, "removed (its files stay)"
			if kind != config.KindStore {
				verb = "removed"
			}
		}
		v := map[string]any{}
		switch kind {
		case config.KindMachine:
			v["endpoints"] = pos[2:]
		case config.KindGroup:
			v["peers"] = commas(values["--machines"])
			v["holders"] = commas(values["--holders"])
		case config.KindStore:
			v["group"], v["sync"], v["holders"] = values["--group"], values["--sync"], commas(values["--holders"])
			if l := values["--symlink"]; l != "" {
				v["symlinks"] = []string{l}
			}
		}
		body["value"] = v
	}
	cfg, err := config.Load(config.ResolvePath(configPath))
	if err != nil {
		return err
	}
	out, err := call(ctx, cfg.Socket, http.MethodPost, "/v1/byhand", body, statusTimeout)
	if err != nil {
		return err
	}
	if jsonOut {
		_, err := stdout.Write(out)
		return err
	}
	if kind == config.KindPeople {
		fmt.Fprintln(stdout, "people's stores: "+pos[0])
		return nil
	}
	fmt.Fprintf(stdout, "%s %s: %s\n", kind, pos[1], verb)
	return nil
}

func commas(s string) []string {
	out := []string{}
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}
