# swath completion

`swath completion` prints a shell completion script for bash, zsh or fish.

## Synopsis

<!-- synopsis:begin -->
```text
swath completion bash|zsh|fish
```
<!-- synopsis:end -->

## Description

The script completes the commands, each command's options (long and short), the choices of an option that
takes one (`--format`, `--color`, `--metadata`), file and directory names where SOURCE or an option takes a
path, and the URL schemes `s3://`, `gs://`, `az://` and `vercel://`. `swath resume` completes the options a resume may
give again, with the spellings that undo a recorded switch. The script is generated from the binary's own
option table, so it always matches the binary that printed it.

## Examples

Homebrew installs the completion files. If your shell does not load them, check its
[Homebrew completion setup](https://docs.brew.sh/Shell-Completion).

To load completion in the current Bash session, run the following line. Add it to
`~/.bashrc` to load it in future interactive sessions.

<!-- example: load-bash -->
```bash
source <(swath completion bash)
```

In zsh, load the script after initializing completion in `~/.zshrc`.

<!-- example: load-zsh -->
```zsh
autoload -Uz compinit
compinit -i
source <(swath completion zsh)
```

For fish, install the generated file from a POSIX shell. This creates or replaces your user's
completion file. Fish loads it on demand.

<!-- example: install-fish -->
```sh
mkdir -p ~/.config/fish/completions
swath completion fish > ~/.config/fish/completions/swath.fish
```

To check that the installed file matches your current binary, compare the two. A match exits 0 with no output.

<!-- example: check-fish -->
```sh
swath completion fish | cmp - ~/.config/fish/completions/swath.fish
```

## Exit status

0, or 2 for a missing or unknown shell.

## See also

[swath(1)](swath.md)
