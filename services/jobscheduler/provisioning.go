package main

import (
	"bufio"
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"gopkg.in/yaml.v3"
)

const _provisionRetries = 3

type YamlPythonConfig struct {
	Version  string   `yaml:"version"`
	Packages []string `yaml:"packages"`
}

type ToolChain interface {
	Provision(ctx context.Context, yamlConfigPath string) (string, error)
	GetToolChainInterpreterPath() string
	GetToolChainDirectory() string
}

type PythonToolChain struct {
	tcIdentifer string
	logger      *slog.Logger

	pythonVersion   string
	interpreterPath string
	toolchainDir    string
	sbom            map[string]string // cache map of the loaded requireemnts.
	// for retries.
}

func NewPythonToolChain(logger *slog.Logger, tcIdentifer string) *PythonToolChain {
	return &PythonToolChain{
		logger:          logger,
		tcIdentifer:     tcIdentifer,
		pythonVersion:   "",
		interpreterPath: "",
		sbom:            nil,
	}
}

func (p *PythonToolChain) loadConfig(yamlConfigPath string) error {

	// slurp whole file data into memory, idc, its a stupid yaml file
	// should not be too expesnive to read.

	data, err := os.ReadFile(yamlConfigPath)
	if err != nil {
		p.logger.Error("could not load yaml config path, this must panic outside.", "error", err)
		return err
	}

	var pyConfig YamlPythonConfig
	err = yaml.Unmarshal(data, &pyConfig)
	if err != nil {
		p.logger.Error("could not load yaml config path, this must panic outside.", "error", err)
		return err
	}

	// now once data s in our strcut, lets start making the relevant thigs out of it
	p.pythonVersion = pyConfig.Version

	// create the map
	sbom := make(map[string]string, len(pyConfig.Packages))
	for _, pkgVerString := range pyConfig.Packages {
		split := strings.Split(pkgVerString, "==")
		if len(split) != 2 {
			p.logger.Error("could not load yaml config path, this must panic outside.", "error", err)
			return fmt.Errorf("config syntax error")
		}

		sbom[split[0]] = split[1]
	}

	p.sbom = sbom
	return nil
}

func (p *PythonToolChain) generateEnvironmentScript(toolchainDir string) error {
	// read loaded sbom and try to generate the script.
	// there are no errors to sepak off here to be honest. i dont care.

	if p.pythonVersion == "" || p.sbom == nil {
		return fmt.Errorf("for some reason load config didnt load?")
	}

	var allCmds []string

	allCmds = append(allCmds, "#!/usr/bin/env bash")
	allCmds = append(allCmds, "set -euo pipefail")
	allCmds = append(allCmds, "")

	// variables
	allCmds = append(allCmds, fmt.Sprintf(`TOOLCHAIN_DIR="%s"`, toolchainDir))
	allCmds = append(allCmds, fmt.Sprintf(`PYTHON_VERSION="%s"`, p.pythonVersion))

	allCmds = append(allCmds, `PYTHON_INSTALL_DIR="$TOOLCHAIN_DIR/python-$PYTHON_VERSION"`)
	allCmds = append(allCmds, `SOURCE_DIR="$TOOLCHAIN_DIR/src"`)
	allCmds = append(allCmds, `VENV_DIR="$TOOLCHAIN_DIR/.venv"`)
	allCmds = append(allCmds, `TARBALL="$SOURCE_DIR/Python-$PYTHON_VERSION.tgz"`)
	allCmds = append(allCmds, `PYTHON_SOURCE_DIR="$SOURCE_DIR/Python-$PYTHON_VERSION"`)
	allCmds = append(allCmds, "")

	// create source directory
	allCmds = append(allCmds, `mkdir -p "$SOURCE_DIR"`)
	allCmds = append(allCmds, "")

	// if we don't already have this Python version installed in the toolchain,
	// download + build it
	allCmds = append(allCmds, `if [ ! -x "$PYTHON_INSTALL_DIR/bin/python3" ]; then`)

	allCmds = append(allCmds,
		`    echo "Python $PYTHON_VERSION not provisioned, downloading source..."`,
	)

	allCmds = append(allCmds,
		`    curl -fL "https://www.python.org/ftp/python/$PYTHON_VERSION/Python-$PYTHON_VERSION.tgz" -o "$TARBALL"`,
	)

	// remove old partially extracted source in case previous provision failed
	allCmds = append(allCmds,
		`    rm -rf "$PYTHON_SOURCE_DIR"`,
	)

	allCmds = append(allCmds,
		`    tar -xzf "$TARBALL" -C "$SOURCE_DIR"`,
	)

	allCmds = append(allCmds,
		`    cd "$PYTHON_SOURCE_DIR"`,
	)

	allCmds = append(allCmds,
		`    ./configure --prefix="$PYTHON_INSTALL_DIR" --with-ensurepip=install`,
	)

	allCmds = append(allCmds,
		`    make -j"$(getconf _NPROCESSORS_ONLN)"`,
	)

	allCmds = append(allCmds,
		`    make install`,
	)

	allCmds = append(allCmds, `fi`)
	allCmds = append(allCmds, "")

	// create the virtual environment
	allCmds = append(allCmds,
		`"$PYTHON_INSTALL_DIR/bin/python3" -m venv "$VENV_DIR"`,
	)

	allCmds = append(allCmds, "")

	// upgrade pip
	allCmds = append(allCmds,
		`"$VENV_DIR/bin/python" -m pip install --upgrade pip setuptools wheel`,
	)

	allCmds = append(allCmds, "")

	allCmds = append(allCmds, "")

	// install all packages from the SBOM
	if len(p.sbom) > 0 {
		var packages []string

		for pkg, version := range p.sbom {
			packages = append(
				packages,
				fmt.Sprintf(`"%s==%s"`, pkg, version),
			)
		}

		allCmds = append(allCmds,
			fmt.Sprintf(
				`"$VENV_DIR/bin/python" -m pip install %s`,
				strings.Join(packages, " "),
			),
		)
	}

	allCmds = append(allCmds, "")
	allCmds = append(allCmds, `echo "Python environment provisioned successfully"`)
	allCmds = append(allCmds, `echo "$VENV_DIR/bin/python"`)

	allCmds = append(allCmds, "")
	allCmds = append(allCmds, `echo "Python environment provisioned successfully"`)
	allCmds = append(allCmds, `echo "$VENV_DIR/bin/python"`)

	// join everything into the actual bash script
	script := strings.Join(allCmds, "\n") + "\n"

	// write script inside toolchain directory
	scriptPath := filepath.Join(toolchainDir, "provision.sh")

	err := os.WriteFile(
		scriptPath,
		[]byte(script),
		0755,
	)
	if err != nil {
		return fmt.Errorf("could not write provisioning script: %w", err)
	}

	// we already know where the interpreter will be once provisioning succeeds
	p.interpreterPath = filepath.Join(
		toolchainDir,
		".venv",
		"bin",
		"python",
	)

	p.logger.Info(
		"generated python provisioning script",
		"script_path", scriptPath,
	)

	return nil
}

func (p *PythonToolChain) interpreterHealthy(ctx context.Context) (bool, error) {
	// here is nothing that impressive just tery to use the interpertger path and try to run
	// if the interpeat path doesnt exsit we can just false, out, no error (since not proviosned) bascilly

	if _, err := os.Stat(p.interpreterPath); err == nil {
		// exists so we can smoke test
		cmd := exec.CommandContext(ctx, p.interpreterPath, "--version")
		stdout, err := cmd.StdoutPipe()
		if err != nil {
			return false, err
		}

		cmd.Stderr = os.Stderr

		if err = cmd.Start(); err != nil {
			return false, err
		}

		var lines []string
		scanner := bufio.NewScanner(stdout)
		for scanner.Scan() {
			lines = append(lines, scanner.Text())
		}

		if err := scanner.Err(); err != nil {
			return false, err
		}

		if err = cmd.Wait(); err != nil {
			return false, err
		}

		if len(strings.Join(lines, "")) > 0 {
			// has some output
			return true, nil
		}

		return false, nil

	} else if os.IsNotExist(err) {
		return false, nil
	} else {
		return false, err
	}

}

func (p *PythonToolChain) Provision(ctx context.Context, yamlConfigPath string) (string, error) {
	// returns the interpreter path
	// now once the config has been loaded in, we will haev to actualy provision evetythig here
	// i need a mkdir worker id.

	// lets first create a directyr in our current dir

	toolchainDir := filepath.Join(".", p.tcIdentifer)
	err := os.Mkdir(toolchainDir, 0755)
	if err != nil {
		p.logger.Error("could not create worker folder environment, we should panic here.", "error", err)
		return "", err
	}

	err = p.loadConfig(yamlConfigPath)
	if err != nil {
		p.logger.Error("could not load yaml config file", "error", err)
		return "", err
	}

	p.toolchainDir = toolchainDir

	// once everyhting is created and ocnfig loaded we can start creating the script and running it.
	// we should have a loop as well, as long as smoketest fails we will try a few times
	// and then quit, its not our job this worker is poionsed

	for i := 0; i < _provisionRetries+1; i++ {
		// this will fail on first run always so thast why retries +1
		status, err := p.interpreterHealthy(ctx)
		if err != nil {
			return "", err
		}

		if status == true {
			break
		}

		// retry.. and sincr we already have sbom map loaded in no need to reread.
		err = p.generateEnvironmentScript(toolchainDir)
		if err != nil {
			return "", err
		}

		// idiot you beed to run the script too.. genuius.

		//run the shit here
	}

	// return interpeator path that we should use to run the script basically. (it should be int he python toolchsin as wel)
	return p.interpreterPath, nil
}

func (p *PythonToolChain) GetToolChainInterpreterPath() string {
	return p.interpreterPath
}

func (p *PythonToolChain) GetToolChainDirectory() string {
	return p.toolchainDir
}
