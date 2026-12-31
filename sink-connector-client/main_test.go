package main

import (
	"encoding/json"
	"flag"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/urfave/cli"
)

func TestGetServerUrl(t *testing.T) {
	flags := flag.NewFlagSet("connector", flag.ContinueOnError)
	flags.String("host", "", "")
	flags.String("port", "", "")
	flags.Bool("secure", false, "")
	c := cli.NewContext(cli.NewApp(), flags, nil)
	require.Equal(t, "http://localhost:7000/start", getServerUrl(START_REPLICATION, c))
	require.NoError(t, flags.Parse([]string{"--secure", "--host", "replica", "--port", "9001"}))
	require.Equal(t, "https://replica:9001/status", getServerUrl(STATUS, c))
}

func TestRequestTruncatedBody(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "10")
		w.Write([]byte("partial"))
	}))
	defer server.Close()
	_, err := request("GET", server.URL, nil)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
}

func TestRequest(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "POST" {
			var data UpdateLsn
			if json.NewDecoder(r.Body).Decode(&data) != nil || data.Lsn != "123" {
				t.Error("unexpected LSN request")
			}
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if r.ContentLength > 0 {
			t.Error("unexpected request body")
		}
		w.Write([]byte("ok"))
	}))
	_, err := request("POST", server.URL, UpdateLsn{Lsn: "123"})
	require.ErrorContains(t, err, "400")
	result, err := request("GET", server.URL, nil)
	require.NoError(t, err)
	require.Equal(t, "ok", result)
	server.Close()
	_, err = request("POST", server.URL, UpdateLsn{Lsn: "123"})
	require.Error(t, err)
}
