// ddb is the command line tool for the DynamoDB SDK's code generator.
//
// # Installation
//
//	go install github.com/acksell/bezos/dynamodb/cmd/ddb@latest
//
// # Commands
//
//	ddb gen    Generate type-safe key constructors and schema files
//
// # Quick Start
//
// Register indexes with indices.Add and add a go:generate directive:
//
//	//go:generate ddb gen
//
//	var _ = indices.Add(index.PrimaryIndex[User]{...})
//
// Generate code and schema files:
//
//	go generate ./...
//
// Or regenerate all packages from CLI:
//
//	ddb gen
package main

import (
	"fmt"
	"os"
)

const version = "0.1.0"

func main() {
	if len(os.Args) < 2 {
		printUsage()
		os.Exit(1)
	}

	cmd := os.Args[1]
	// Remove the subcommand from args so flag parsing works
	os.Args = append([]string{os.Args[0]}, os.Args[2:]...)

	var err error
	switch cmd {
	case "gen", "generate":
		err = runGen()
	case "help", "-h", "--help":
		printUsage()
		return
	case "version", "-v", "--version":
		fmt.Printf("ddb version %s\n", version)
		return
	default:
		fmt.Fprintf(os.Stderr, "ddb: unknown command %q\n\n", cmd)
		printUsage()
		os.Exit(1)
	}

	if err != nil {
		fmt.Fprintf(os.Stderr, "ddb %s: %v\n", cmd, err)
		os.Exit(1)
	}
}

func printUsage() {
	fmt.Println(`ddb - DynamoDB development tools

Usage:
  ddb <command> [flags]

Commands:
  gen     Generate type-safe key constructors and schema files

Examples:
  ddb gen

Run 'ddb <command> --help' for more information on a command.`)
}
