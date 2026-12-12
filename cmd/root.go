package cmd

import "github.com/spf13/cobra"

func Execute() error {
	root := &cobra.Command{Use: "events", Short: "Twelve Data alert engine"}
	root.AddCommand(serveCmd(), loadtestCmd())
	return root.Execute()
}
