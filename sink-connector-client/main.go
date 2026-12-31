package main

import (
	"fmt"
	"github.com/levigross/grequests"
	"github.com/tidwall/pretty"
	cli "github.com/urfave/cli"
	"io"
	"log"
	"os"
	"time"
)

type UpdateBinLog struct {
	File           string `json:"binlog_file"`
	Position       string `json:"binlog_position"`
	Gtid           string `json:"gtid"`
	SourceHost     string `json:"source_host"`
	SourcePort     string `json:"source_port"`
	SourceUser     string `json:"source_user"`
	SourcePassword string `json:"source_password"`
}

type UpdateLsn struct {
	Lsn string `json:"lsn"`
}

const (
	START_REPLICATION_COMMAND     = "start_replica"
	STOP_REPLICATION_COMAND       = "stop_replica"
	STATUS_COMMAND                = "show_replica_status"
	UPDATE_BINLOG_COMMAND         = "change_replication_source"
	UPDATE_LSN_COMMAND            = "lsn"
	DELETE_OFFSETS_COMMAND        = "delete_offsets"
	DELETE_SCHEMA_HISTORY_COMMAND = "delete_schema_history"
)

const (
	START_REPLICATION     = "start"
	STOP_REPLICATION      = "stop"
	RESTART_REPLICATION   = "restart"
	STATUS                = "status"
	UPDATE_BINLOG         = "binlog"
	UPDATE_LSN            = "lsn"
	DELETE_OFFSETS        = "offsets"
	DELETE_SCHEMA_HISTORY = "schema-history"
)

func request(method, url string, body interface{}) (string, error) {
	options := &grequests.RequestOptions{JSON: body}
	resp, err := grequests.DoRegularRequest(method, url, options)
	if err != nil {
		return "", err
	}
	defer resp.RawResponse.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("%s %s failed with HTTP %d", method, url, resp.StatusCode)
	}
	data, err := io.ReadAll(resp.RawResponse.Body)
	return string(data), err
}

/*
*
Function to get server url based on the parameters passed
*/
func getServerUrl(action string, c *cli.Context) string {

	var scheme = "http://"
	var hostname = "localhost"
	var port = "7000"
	if c.GlobalString("host") != "" {
		hostname = c.GlobalString("host")
	}
	if c.GlobalString("port") != "" {
		port = c.GlobalString("port")
	}
	if c.GlobalBool("secure") {
		scheme = "https://"
	}

	var serverUrl = scheme + hostname + ":" + port + "/" + action

	return serverUrl
}

func main() {
	app := cli.NewApp()
	app.EnableBashCompletion = true
	app.Name = "Sink Connector Lightweight CLI"
	app.Usage = "CLI for Sink Connector Lightweight, operations to get status, start/stop replication and set binlog/gtid position"
	app.Flags = []cli.Flag{
		cli.StringFlag{
			Name:     "host",
			Usage:    "Host server address of sink connector",
			Required: false,
		},
		cli.StringFlag{
			Name:     "port",
			Usage:    "Port of sink connector",
			Required: false,
		},
		cli.BoolFlag{
			Name:     "secure",
			Usage:    "If true, then use https, else http",
			Required: false,
		},
	}

	// define command for our client
	app.Commands = []cli.Command{

		{
			Name:  START_REPLICATION_COMMAND,
			Usage: "Start the replication",
			Action: func(c *cli.Context) error {
				var serverUrl = getServerUrl(START_REPLICATION, c)
				resp, err := request("GET", serverUrl, nil)
				if err != nil {
					return err
				}
				log.Println(resp)
				return nil
			},
		},
		{
			Name:  STOP_REPLICATION_COMAND,
			Usage: "Stop the replication",
			Action: func(c *cli.Context) error {
				log.Println("***** Stopping replication..... *****")
				var serverUrl = getServerUrl(STOP_REPLICATION, c)
				resp, err := request("GET", serverUrl, nil)
				if err != nil {
					return err
				}
				log.Println(resp)
				log.Println("***** Replication stopped successfully *****")
				return nil
			},
		},
		// Restart
		{
			Name:  RESTART_REPLICATION,
			Usage: "Restart the replication, this was also reload the configuration file from disk",
			Action: func(c *cli.Context) error {
				log.Println("***** Restarting replication..... *****")
				var serverUrl = getServerUrl(RESTART_REPLICATION, c)
				resp, err := request("GET", serverUrl, nil)
				if err != nil {
					return err
				}
				log.Println(resp)
				log.Println("***** Replication restarted successfully and configuration file reloaded from disk *****")
				return nil
			},
		},
		{
			Name: STATUS_COMMAND,
			//Aliases: []string{"c"},
			Usage: "Status of replication",
			Action: func(c *cli.Context) error {
				var serverUrl = getServerUrl(STATUS, c)
				resp, err := request("GET", serverUrl, nil)
				if err != nil {
					return err
				}

				fmt.Println(string(pretty.Pretty([]byte(resp))))
				return nil
			},
		},
		{
			Name:  UPDATE_BINLOG_COMMAND,
			Usage: "Update binlog file/position and gtids",
			Flags: []cli.Flag{
				cli.StringFlag{
					Name:     "binlog_file",
					Usage:    "Set binlog file",
					Required: false,
				},
				cli.StringFlag{
					Name:     "binlog_position",
					Usage:    "Set binlog position",
					Required: false,
				},
				cli.StringFlag{
					Name:     "gtid",
					Usage:    "Set GTID",
					Required: false,
				},

				cli.StringFlag{
					Name:     "source_host",
					Usage:    "Source Hostname",
					Required: false,
				},

				cli.StringFlag{
					Name:     "source_port",
					Usage:    "Source Port",
					Required: false,
				},

				cli.StringFlag{
					Name:     "source_username",
					Usage:    "Source Username",
					Required: false,
				},

				cli.StringFlag{
					Name:     "source_password",
					Usage:    "Source Password",
					Required: false,
				},
			},
			Action: handleUpdateBinLogAction,
		},
		{
			Name:  UPDATE_LSN_COMMAND,
			Usage: "Update lsn(For postgreSQL)",
			Flags: []cli.Flag{
				cli.StringFlag{
					Name:     "lsn",
					Usage:    "Set LSN position(For PostgreSQL)",
					Required: true,
				},
			},
			Action: handleUpdateLsn,
		},
		{
			Name:   DELETE_OFFSETS_COMMAND,
			Usage:  "Delete offsets from the sink connector",
			Action: handleDeleteOffsets,
		},
		{
			Name:   DELETE_SCHEMA_HISTORY_COMMAND,
			Usage:  "Delete schema history from the sink connector",
			Action: handleDeleteSchemaHistory,
		},
	}
	app.Version = "1.0"
	if err := app.Run(os.Args); err != nil {
		log.Fatal(err)
	}
}

func handleDeleteOffsets(c *cli.Context) error {
	log.Println("***** Delete offsets from the sink connector *****")
	log.Println("Are you sure you want to continue? (y/n): ")
	var userInput string
	fmt.Scanln(&userInput)
	if userInput != "y" {
		log.Println("Exiting...")
		return nil
	} else {
		log.Println("Continuing...")
	}
	// Call a REST DELETE API to delete offsets from the sink connector
	var deleteOffsetsUrl = getServerUrl(DELETE_OFFSETS, c)
	log.Println("Sending request to URL: " + deleteOffsetsUrl)
	_, err := request("DELETE", deleteOffsetsUrl, nil)
	if err == nil {
		log.Println("Deletion successful")
	}
	return err
}

func handleDeleteSchemaHistory(c *cli.Context) error {
	log.Println("***** Delete schema history from the sink connector *****")
	log.Println("Are you sure you want to continue? (y/n): ")
	var userInput string
	fmt.Scanln(&userInput)
	if userInput != "y" {
		log.Println("Exiting...")
		return nil
	} else {
		log.Println("Continuing...")
	}
	// Call a REST DELETE API to delete offsets from the sink connector
	var deleteOffsetsUrl = getServerUrl(DELETE_SCHEMA_HISTORY, c)
	log.Println("Sending request to URL: " + deleteOffsetsUrl)
	_, err := request("DELETE", deleteOffsetsUrl, nil)
	if err == nil {
		log.Println("Deletion successful")
	}
	return err
}

func handleUpdateLsn(c *cli.Context) error {
	var lsnPosition = c.String("lsn")
	log.Println("***** lsn position:", lsnPosition+"   *****")
	log.Println("Are you sure you want to continue? (y/n): ")
	var userInput string
	fmt.Scanln(&userInput)
	if userInput != "y" {
		log.Println("Exiting...")
		return nil
	} else {
		log.Println("Continuing...")
	}

	// Step1: Stop replication
	log.Println("Stopping replication...")
	var stopUrl = getServerUrl(STOP_REPLICATION, c)
	if _, err := request("GET", stopUrl, nil); err != nil {
		return err
	}
	time.Sleep(5 * time.Second)

	if _, err := request("POST", getServerUrl(UPDATE_LSN, c), UpdateLsn{Lsn: lsnPosition}); err != nil {
		return fmt.Errorf("replication stopped, LSN update failed: %w", err)
	}

	time.Sleep(10 * time.Second)
	response, err := request("GET", getServerUrl(START_REPLICATION, c), nil)
	if err != nil {
		return err
	}
	log.Println(response)
	return nil
}

/*
*
Function to handle update binlog action
which is used to set binlog file/position and gtids
*/
func handleUpdateBinLogAction(c *cli.Context) error {
	var binlogFile = c.String("binlog_file")
	var binlogPos = c.String("binlog_position")
	var gtid = c.String("gtid")
	var sourceHost = c.String("source_host")
	var sourcePort = c.String("source_port")
	var sourceUsername = c.String("source_username")
	var sourcePassword = c.String("source_password")

	log.Println("***** binlog file: ", binlogFile+"   *****")
	log.Println("***** binlog position:", binlogPos+"   *****")
	log.Println("*****  GTID:", gtid+"   *****")
	log.Println("*****  Source Host:", sourceHost+"   *****")
	log.Println("*****  Source Port:", sourcePort+"   *****")
	log.Println("*****  Source Username:", sourceUsername+"   *****")

	log.Println("Are you sure you want to continue? (y/n): ")
	var userInput string
	fmt.Scanln(&userInput)
	if userInput != "y" {
		log.Println("Exiting...")
		return nil
	} else {
		log.Println("Continuing...")
	}

	// Step2: Update binlog position
	log.Println("Updating binlog file/position and gtids...")
	var updateBinLogBody = UpdateBinLog{File: binlogFile, Position: binlogPos, Gtid: gtid, SourceHost: sourceHost, SourcePort: sourcePort, SourceUser: sourceUsername, SourcePassword: sourcePassword}
	response, err := request("POST", getServerUrl(UPDATE_BINLOG, c), updateBinLogBody)
	if err != nil {
		return fmt.Errorf("check that replication is stopped: %w", err)
	}
	log.Println(response)
	return nil
}
