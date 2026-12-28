package main

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"flag"
	"io"
	"log"
	"math/big"
	"net/http"
	"os"
	"time"
)

func main() {
	listen := flag.String("listen", ":7070", "address for the other machines")
	port := flag.String("port", "8080", "local port for agents, or for llama-server on a node")
	flag.Parse()

	config, _, err := secure(os.Getenv("CORTEXPLANE_SECRET"))
	if err != nil {
		log.Fatal(err)
	}
	server := &http.Server{Addr: *listen, TLSConfig: config, ErrorLog: log.New(io.Discard, "", 0)}
	log.Printf("agents: http://127.0.0.1:%s/v1, nodes: %s", *port, *listen)
	log.Fatal(server.ListenAndServeTLS("", ""))
}

func secure(secret string) (*tls.Config, *http.Client, error) {
	if len(secret) < 32 {
		return nil, nil, errors.New("set CORTEXPLANE_SECRET first, openssl rand -hex 32 makes a good one")
	}
	seed := sha256.Sum256([]byte(secret))
	key := ed25519.NewKeyFromSeed(seed[:])
	expires := time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC)
	template := &x509.Certificate{SerialNumber: big.NewInt(1), DNSNames: []string{"cortexplane"}, NotAfter: expires}
	der, _ := x509.CreateCertificate(rand.Reader, template, template, key.Public(), key)
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, nil, err
	}
	trusted := x509.NewCertPool()
	trusted.AddCert(cert)
	config := &tls.Config{
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}},
		ServerName:   "cortexplane", RootCAs: trusted,
		ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: trusted,
	}
	return config, &http.Client{Transport: &http.Transport{TLSClientConfig: config.Clone()}}, nil
}
