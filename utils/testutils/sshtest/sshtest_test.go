package sshtest

import (
	"io"
	"net"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/ssh"
)

func TestBastion(t *testing.T) {
	testCases := []struct {
		name string
		// open opens a channel through a client logged in to the bastion.
		open    func(t *testing.T, client *ssh.Client) error
		wantErr string
	}{
		{
			name: "forwards a channel to the address it names",
			open: func(t *testing.T, client *ssh.Client) error {
				conn, err := client.Dial("tcp", echoServer(t))
				if err != nil {
					return err
				}
				defer conn.Close()
				_, err = conn.Write([]byte("ping"))
				require.NoError(t, err)
				reply := make([]byte, 4)
				_, err = io.ReadFull(conn, reply)
				require.NoError(t, err)
				require.Equal(t, "ping", string(reply))
				return nil
			},
		},
		{
			name: "refuses a session, since it only forwards ports",
			open: func(_ *testing.T, client *ssh.Client) error {
				_, err := client.NewSession()
				return err
			},
			wantErr: "the bastion only forwards ports",
		},
		{
			name: "refuses a forward whose target it cannot read",
			open: func(_ *testing.T, client *ssh.Client) error {
				_, _, err := client.OpenChannel("direct-tcpip", []byte("not a target"))
				return err
			},
			wantErr: "unmarshal error for field Host",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			client, err := Bastion(t).SetupSSHConnection()
			require.NoError(t, err)
			t.Cleanup(func() { _ = client.Close() })

			err = tc.open(t, client)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
		})
	}
}

// echoServer listens on a free local port and writes back whatever its first connection sends.
func echoServer(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		_, _ = io.Copy(conn, conn)
	}()
	return listener.Addr().String()
}
