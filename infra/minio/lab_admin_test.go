package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"encoding/csv"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/minio/madmin-go/v3"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
)

var testPolicies = map[string]json.RawMessage{
	"reader": json.RawMessage(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:GetBucketLocation","s3:ListBucket"],"Resource":["arn:aws:s3:::fabric-inventory-demo"]},{"Effect":"Allow","Action":["s3:GetObject"],"Resource":["arn:aws:s3:::fabric-inventory-demo/staging","arn:aws:s3:::fabric-inventory-demo/staging/*","arn:aws:s3:::fabric-inventory-demo/bronze","arn:aws:s3:::fabric-inventory-demo/bronze/*","arn:aws:s3:::fabric-inventory-demo/silver","arn:aws:s3:::fabric-inventory-demo/silver/*","arn:aws:s3:::fabric-inventory-demo/gold","arn:aws:s3:::fabric-inventory-demo/gold/*","arn:aws:s3:::fabric-inventory-demo/iceberg","arn:aws:s3:::fabric-inventory-demo/iceberg/*"]}]}`),
	"writer": json.RawMessage(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:GetBucketLocation"],"Resource":["arn:aws:s3:::fabric-inventory-demo"]},{"Effect":"Allow","Action":["s3:ListBucket"],"Resource":["arn:aws:s3:::fabric-inventory-demo"],"Condition":{"StringLike":{"s3:prefix":["bronze","bronze/*","silver","silver/*","gold","gold/*"]}}},{"Effect":"Allow","Action":["s3:GetObject","s3:PutObject","s3:DeleteObject"],"Resource":["arn:aws:s3:::fabric-inventory-demo/bronze/*","arn:aws:s3:::fabric-inventory-demo/silver/*","arn:aws:s3:::fabric-inventory-demo/gold/*"]}]}`),
	"reset":  json.RawMessage(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:GetBucketVersioning"],"Resource":["arn:aws:s3:::fabric-inventory-demo"]},{"Effect":"Allow","Action":["s3:ListBucket"],"Resource":["arn:aws:s3:::fabric-inventory-demo"],"Condition":{"StringLike":{"s3:prefix":["bronze","bronze/*","silver","silver/*","gold","gold/*","iceberg","iceberg/*"]}}},{"Effect":"Allow","Action":["s3:PutObject","s3:DeleteObject"],"Resource":["arn:aws:s3:::fabric-inventory-demo/bronze/*","arn:aws:s3:::fabric-inventory-demo/silver/*","arn:aws:s3:::fabric-inventory-demo/gold/*"]}]}`),
}

func TestMain(m *testing.M) {
	if os.Getenv("MINIO_HELPER_TEST") == "1" {
		main()
		return
	}
	os.Exit(m.Run())
}

func randomValue() string {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return fmt.Sprintf("%x", b)
}

func localPort(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

func syntheticSeeds() map[string]string {
	seeds := map[string]string{}
	for file := 1; file <= 2; file++ {
		var buffer bytes.Buffer
		writer := csv.NewWriter(&buffer)
		writer.Write(rawFields)
		var first, last []string
		for site := 1 + (file-1)*3; site <= file*3; site++ {
			for product := 1; product <= 24; product++ {
				row := []string{"20261116", "2026-11-16", fmt.Sprint(site), fmt.Sprint(product), "10", "2", "3", "4", "5", fmt.Sprintf("Site %d", site), fmt.Sprintf("Region %d", site), fmt.Sprintf("SKU %d", product), fmt.Sprintf("Product %d", product), "Family", "Unit"}
				if first == nil {
					first = row
				}
				last = row
				writer.Write(row)
			}
		}
		if file == 1 {
			writer.Write(first)
		} else {
			malformed := append([]string(nil), last...)
			malformed[4] = "not-a-quantity"
			writer.Write(malformed)
		}
		writer.Flush()
		seeds[fmt.Sprintf("staging/inventory_stock_20261116_000000_%03d.csv", file)] = buffer.String()
	}
	return seeds
}

func lab(t *testing.T) (request, *minio.Client, *madmin.AdminClient) {
	t.Helper()
	binary := os.Getenv("MINIO_TEST_BINARY")
	if binary == "" {
		var err error
		binary, err = exec.LookPath("minio")
		if err != nil {
			t.Skip("set MINIO_TEST_BINARY or install MinIO to run local integration tests")
		}
	}
	base := t.TempDir()
	certdir := filepath.Join(base, "certs")
	data := filepath.Join(base, "data")
	if err := os.MkdirAll(certdir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(data, 0700); err != nil {
		t.Fatal(err)
	}
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	caCert := &x509.Certificate{SerialNumber: big.NewInt(1), NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	caDER, err := x509.CreateCertificate(rand.Reader, caCert, caCert, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
	serverKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	serverCert := &x509.Certificate{SerialNumber: big.NewInt(2), NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	der, err := x509.CreateCertificate(rand.Reader, serverCert, caCert, &serverKey.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(serverKey)})
	if err := os.WriteFile(filepath.Join(certdir, "public.crt"), certPEM, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(certdir, "private.key"), keyPEM, 0600); err != nil {
		t.Fatal(err)
	}
	in := request{Endpoint: localPort(t), CA: string(caPEM), Root: identity{Access: randomValue(), Secret: randomValue()}, Users: map[string]identity{}, Policies: map[string]json.RawMessage{}, Seeds: syntheticSeeds()}
	for _, role := range []string{"reader", "writer", "reset"} {
		in.Users[role] = identity{Access: randomValue(), Secret: randomValue()}
		in.Policies[role] = testPolicies[role]
	}
	cmd := exec.Command(binary, "server", "--address", in.Endpoint, "--console-address", localPort(t), "--certs-dir", certdir, data)
	cmd.Env = append(os.Environ(), "MINIO_ROOT_USER="+in.Root.Access, "MINIO_ROOT_PASSWORD="+in.Root.Secret, "MINIO_BROWSER=off", "MINIO_UPDATE=off")
	var output bytes.Buffer
	cmd.Stdout, cmd.Stderr = &output, &output
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := cmd.Process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
			t.Errorf("stop disposable MinIO PID %d: %v", cmd.Process.Pid, err)
		}
		wait := make(chan error, 1)
		go func() { wait <- cmd.Wait() }()
		select {
		case err := <-wait:
			if _, terminated := err.(*exec.ExitError); err != nil && !terminated {
				t.Errorf("wait for disposable MinIO PID %d: %v", cmd.Process.Pid, err)
			}
		case <-time.After(30 * time.Second):
			t.Errorf("timed out waiting for disposable MinIO PID %d", cmd.Process.Pid)
		}
	})
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM(caPEM)
	transport := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}}
	root, err := client(in.Endpoint, in.Root, transport)
	if err != nil {
		t.Fatal(err)
	}
	admin, err := madmin.NewWithOptions(in.Endpoint, &madmin.Options{Creds: credentials.NewStaticV4(in.Root.Access, in.Root.Secret, ""), Secure: true, Transport: transport})
	if err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(30 * time.Second); ; {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		_, err = root.ListBuckets(ctx)
		cancel()
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("server not ready: %v %s", err, output.String())
		}
		time.Sleep(200 * time.Millisecond)
	}
	return in, root, admin
}

func invoke(t *testing.T, input request, args ...string) (int, string) {
	t.Helper()
	payload, err := json.Marshal(input)
	if err != nil {
		t.Fatal(err)
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(exe, args...)
	cmd.Env = append(os.Environ(), "MINIO_HELPER_TEST=1")
	cmd.Stdin = bytes.NewReader(payload)
	out, err := cmd.CombinedOutput()
	if err == nil {
		return 0, string(out)
	}
	if exit, ok := err.(*exec.ExitError); ok {
		return exit.ExitCode(), string(out)
	}
	t.Fatal(err)
	return -1, ""
}

func addPermission(t *testing.T, in *request, role, action, resource string) {
	t.Helper()
	var policy map[string]any
	if err := json.Unmarshal(in.Policies[role], &policy); err != nil {
		t.Fatal(err)
	}
	policy["Statement"] = append(policy["Statement"].([]any), map[string]any{"Effect": "Allow", "Action": []string{action}, "Resource": []string{resource}})
	changed, err := json.Marshal(policy)
	if err != nil {
		t.Fatal(err)
	}
	in.Policies[role] = changed
}

func noProbes(t *testing.T, root *minio.Client) {
	t.Helper()
	for item := range root.ListObjects(context.Background(), bucket, minio.ListObjectsOptions{Recursive: true}) {
		if item.Err != nil {
			t.Fatal(item.Err)
		}
		if strings.Contains(item.Key, "__permission_probe_") {
			t.Fatalf("disposable probe remains: %s", item.Key)
		}
	}
}

func assertSeeds(t *testing.T, in request, root *minio.Client) {
	t.Helper()
	for key, expected := range in.Seeds {
		obj, err := root.GetObject(context.Background(), bucket, key, minio.GetObjectOptions{})
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(obj)
		obj.Close()
		if err != nil || string(data) != expected {
			t.Fatalf("seed mismatch: %s: %v", key, err)
		}
	}
}

func TestPlanBaselineAndRetry(t *testing.T) {
	in, root, _ := lab(t)
	for _, check := range []struct {
		args []string
		code int
	}{{nil, 0}, {[]string{"--bad"}, 2}, {[]string{"--confirm"}, 0}, {[]string{"--confirm"}, 1}} {
		code, output := invoke(t, in, check.args...)
		if code != check.code {
			t.Fatalf("args %v: exit %d: %s", check.args, code, output)
		}
	}
	assertSeeds(t, in, root)
	noProbes(t, root)
}

func TestReaderCanCheckShortcutRoots(t *testing.T) {
	in, _, _ := lab(t)
	if code, output := invoke(t, in, "--confirm"); code != 0 {
		t.Fatalf("provision exit %d: %s", code, output)
	}
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM([]byte(in.CA))
	transport := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}}
	reader, err := client(in.Endpoint, in.Users["reader"], transport)
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"staging", "bronze", "silver", "gold"} {
		_, err := reader.StatObject(context.Background(), bucket, key, minio.StatObjectOptions{})
		if response := minio.ToErrorResponse(err); response.StatusCode != http.StatusNotFound {
			t.Errorf("HEAD %s: expected missing object, got %v", key, err)
		}
	}
}

func TestExistingRootServiceAccount(t *testing.T) {
	in, root, admin := lab(t)
	_, err := admin.AddServiceAccount(context.Background(), madmin.AddServiceAccountReq{AccessKey: randomValue()[:16], SecretKey: randomValue()})
	if err != nil {
		t.Fatal(err)
	}
	users, err := admin.ListUsers(context.Background())
	if err != nil || len(users) != 0 {
		t.Fatalf("expected service account absent from ListUsers: %v", err)
	}
	code, output := invoke(t, in, "--confirm")
	buckets, err := root.ListBuckets(context.Background())
	if err != nil || code == 0 || len(buckets) != 0 || !strings.Contains(output, "service accounts") {
		t.Fatalf("exit %d buckets %d error %v: %s", code, len(buckets), err, output)
	}
}

func TestExistingEmptyGroupPreflight(t *testing.T) {
	in, root, admin := lab(t)
	ctx := context.Background()
	if err := admin.UpdateGroupMembers(ctx, madmin.GroupAddRemove{Group: "foreign-group", Members: []string{}}); err != nil {
		t.Fatal(err)
	}
	code, output := invoke(t, in, "--confirm")
	buckets, err := root.ListBuckets(ctx)
	groups, groupErr := admin.ListGroups(ctx)
	if code != 1 || err != nil || len(buckets) != 0 || groupErr != nil || len(groups) != 1 || groups[0] != "foreign-group" {
		t.Fatalf("exit=%d buckets=%v groups=%v errors=%v,%v output=%q", code, buckets, groups, err, groupErr, output)
	}
}

type failGroupsTransport struct{ next http.RoundTripper }

func (tr failGroupsTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if strings.HasSuffix(req.URL.Path, "/groups") {
		return nil, fmt.Errorf("injected group inspection failure")
	}
	return tr.next.RoundTrip(req)
}

func TestUnavailableGroupInspectionFailsClosed(t *testing.T) {
	in, root, _ := lab(t)
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM([]byte(in.CA))
	transport := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}}
	err := runWithTransport(in, failGroupsTransport{transport})
	buckets, listErr := root.ListBuckets(context.Background())
	if err == nil || !strings.Contains(err.Error(), "inspect groups") || listErr != nil || len(buckets) != 0 {
		t.Fatalf("error=%v buckets=%v list error=%v", err, buckets, listErr)
	}
}

func TestCredentialNeverPrintedInDiagnostic(t *testing.T) {
	in, root, _ := lab(t)
	in.Root.Secret = "SignatureDoesNotMatch"
	code, output := invoke(t, in, "--confirm")
	buckets, err := root.ListBuckets(context.Background())
	if code != 1 || err != nil || len(buckets) != 0 || strings.Contains(output, in.Root.Secret) || !strings.Contains(output, "inspect bucket") {
		t.Fatalf("exit=%d buckets=%d err=%v output=%q", code, len(buckets), err, output)
	}
	in.Users["reader"] = identity{Access: "inspect", Secret: "configured"}
	if got := safeOutput(in, "inspect bucket\n"); got != "" {
		t.Fatalf("credential matched diagnostic: %q", got)
	}
	if got := safeOutput(in, "unrelated diagnostic\n"); got != "unrelated diagnostic\n" {
		t.Fatalf("safe diagnostic suppressed: %q", got)
	}
}

type mismatchedDeleteTransport struct{ next http.RoundTripper }

func (tr mismatchedDeleteTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Method == http.MethodDelete {
		req = req.Clone(req.Context())
		req.Header.Set("If-Match", `"not-the-object-etag"`)
	}
	return tr.next.RoundTrip(req)
}

func TestMinioIgnoresDeleteIfMatch(t *testing.T) {
	in, root, _ := lab(t)
	ctx := context.Background()
	if err := root.MakeBucket(ctx, bucket, minio.MakeBucketOptions{Region: "us-east-1"}); err != nil {
		t.Fatal(err)
	}
	key := "bronze/" + randomValue()
	if _, err := root.PutObject(ctx, bucket, key, strings.NewReader("own object"), 10, minio.PutObjectOptions{}); err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM([]byte(in.CA))
	transport := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}}
	check, err := client(in.Endpoint, in.Root, mismatchedDeleteTransport{transport})
	if err != nil {
		t.Fatal(err)
	}
	if err := check.RemoveObject(ctx, bucket, key, minio.RemoveObjectOptions{}); err != nil {
		t.Fatalf("mismatched conditional delete rejected: %v", err)
	}
	if _, err := root.StatObject(ctx, bucket, key, minio.StatObjectOptions{}); minio.ToErrorResponse(err).Code != "NoSuchKey" {
		t.Fatalf("object was not deleted despite mismatched If-Match: %v", err)
	}
}

func TestMinioConditionalPutDoesNotOverwrite(t *testing.T) {
	_, root, _ := lab(t)
	ctx := context.Background()
	if err := root.MakeBucket(ctx, bucket, minio.MakeBucketOptions{Region: "us-east-1"}); err != nil {
		t.Fatal(err)
	}
	key := "staging/" + randomValue()
	if _, err := root.PutObject(ctx, bucket, key, strings.NewReader("foreign"), 7, minio.PutObjectOptions{}); err != nil {
		t.Fatal(err)
	}
	opts := minio.PutObjectOptions{DisableMultipart: true}
	opts.SetMatchETagExcept("*")
	if _, err := root.PutObject(ctx, bucket, key, strings.NewReader("x"), 1, opts); minio.ToErrorResponse(err).Code != "PreconditionFailed" {
		t.Fatalf("conditional collision was not rejected: %v", err)
	}
	obj, err := root.GetObject(ctx, bucket, key, minio.GetObjectOptions{})
	if err != nil {
		t.Fatal(err)
	}
	data, readErr := io.ReadAll(obj)
	closeErr := obj.Close()
	if readErr != nil || closeErr != nil || string(data) != "foreign" {
		t.Fatalf("existing object changed: data=%q read=%v close=%v", data, readErr, closeErr)
	}
}

func TestProbeCollisionAndUncreatedKeyArePreserved(t *testing.T) {
	_, root, _ := lab(t)
	ctx := context.Background()
	if err := root.MakeBucket(ctx, bucket, minio.MakeBucketOptions{Region: "us-east-1"}); err != nil {
		t.Fatal(err)
	}
	key := "staging/__permission_probe_" + strings.Repeat("42", 16)
	if _, err := root.PutObject(ctx, bucket, key, strings.NewReader("foreign"), 7, minio.PutObjectOptions{}); err != nil {
		t.Fatal(err)
	}
	original := rand.Reader
	defer func() { rand.Reader = original }()
	forced := func() { rand.Reader = io.MultiReader(bytes.NewReader(bytes.Repeat([]byte{0x42}, 16)), original) }
	forced()
	err := probe(root, "staging/", func(p *probeObject) error {
		if p.key != key {
			t.Fatalf("unexpected probe key %q", p.key)
		}
		return fmt.Errorf("injected failure before creation")
	})
	if err == nil || !strings.Contains(err.Error(), "injected failure") {
		t.Fatalf("missing action failure: %v", err)
	}
	forced()
	err = stagingProbes(ctx, root, root, "unrestricted")
	rand.Reader = original
	if err == nil || !strings.Contains(err.Error(), "inspect before retrying") {
		t.Fatalf("collision was not reported: %v", err)
	}
	obj, err := root.GetObject(ctx, bucket, key, minio.GetObjectOptions{})
	if err != nil {
		t.Fatal(err)
	}
	data, readErr := io.ReadAll(obj)
	closeErr := obj.Close()
	if readErr != nil || closeErr != nil || string(data) != "foreign" {
		t.Fatalf("foreign object changed: data=%q read=%v close=%v", data, readErr, closeErr)
	}
	key = strings.Replace(key, "staging/", "bronze/", 1)
	if _, err := root.PutObject(ctx, bucket, key, strings.NewReader("foreign"), 7, minio.PutObjectOptions{}); err != nil {
		t.Fatal(err)
	}
	forced()
	err = probe(root, "bronze/", func(p *probeObject) error {
		return failureIf("write probe", p.create(ctx, root))
	})
	rand.Reader = original
	if err == nil || !strings.Contains(err.Error(), "inspect before retrying") {
		t.Fatalf("output collision was not reported: %v", err)
	}
	obj, err = root.GetObject(ctx, bucket, key, minio.GetObjectOptions{})
	if err != nil {
		t.Fatal(err)
	}
	data, readErr = io.ReadAll(obj)
	closeErr = obj.Close()
	if readErr != nil || closeErr != nil || string(data) != "foreign" {
		t.Fatalf("foreign output object changed: data=%q read=%v close=%v", data, readErr, closeErr)
	}
}

func TestProbeDeniedWriteDoesNotDelete(t *testing.T) {
	in, root, admin := lab(t)
	ctx := context.Background()
	if err := root.MakeBucket(ctx, bucket, minio.MakeBucketOptions{Region: "us-east-1"}); err != nil {
		t.Fatal(err)
	}
	user := in.Users["reader"]
	if err := admin.AddUser(ctx, user.Access, user.Secret); err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM([]byte(in.CA))
	transport := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}}
	scoped, err := client(in.Endpoint, user, transport)
	if err != nil {
		t.Fatal(err)
	}
	recorder := &deleteRecordingTransport{next: transport}
	cleanup, err := client(in.Endpoint, in.Root, recorder)
	if err != nil {
		t.Fatal(err)
	}
	err = probe(cleanup, "staging/", func(p *probeObject) error {
		return denied("staging write", p.create(ctx, scoped))
	})
	if err != nil || recorder.count.Load() != 0 {
		t.Fatalf("denied write: err=%v cleanup deletes=%d", err, recorder.count.Load())
	}
}

func TestUnexpectedStagingWriteCleansOnlyProbe(t *testing.T) {
	_, root, _ := lab(t)
	ctx := context.Background()
	if err := root.MakeBucket(ctx, bucket, minio.MakeBucketOptions{Region: "us-east-1"}); err != nil {
		t.Fatal(err)
	}
	if _, err := root.PutObject(ctx, bucket, "staging/keep", strings.NewReader("keep"), 4, minio.PutObjectOptions{}); err != nil {
		t.Fatal(err)
	}
	err := stagingProbes(ctx, root, root, "unrestricted")
	if err == nil || !strings.Contains(err.Error(), "was not explicitly denied") {
		t.Fatalf("unexpected permitted write not reported: %v", err)
	}
	noProbes(t, root)
	obj, err := root.GetObject(ctx, bucket, "staging/keep", minio.GetObjectOptions{})
	if err != nil {
		t.Fatal(err)
	}
	data, readErr := io.ReadAll(obj)
	closeErr := obj.Close()
	if readErr != nil || closeErr != nil || string(data) != "keep" {
		t.Fatalf("staging object changed: data=%q read=%v close=%v", data, readErr, closeErr)
	}
}

type deleteRecordingTransport struct {
	next  http.RoundTripper
	count atomic.Int32
}

func (tr *deleteRecordingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Method == http.MethodDelete {
		tr.count.Add(1)
	}
	return tr.next.RoundTrip(req)
}

type ambiguousDeleteTransport struct {
	next    http.RoundTripper
	forward bool
	count   atomic.Int32
}

func (tr *ambiguousDeleteTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Method == http.MethodDelete {
		tr.count.Add(1)
		if tr.forward {
			resp, err := tr.next.RoundTrip(req)
			if err != nil {
				return resp, err
			}
			resp.Body.Close()
		}
		return nil, fmt.Errorf("injected ambiguous delete")
	}
	return tr.next.RoundTrip(req)
}

func TestProbeAmbiguousDeleteDoesNotRetry(t *testing.T) {
	in, root, _ := lab(t)
	ctx := context.Background()
	if err := root.MakeBucket(ctx, bucket, minio.MakeBucketOptions{Region: "us-east-1"}); err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM([]byte(in.CA))
	transport := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}}
	for _, forward := range []bool{false, true} {
		t.Run(fmt.Sprint(forward), func(t *testing.T) {
			recorder := &deleteRecordingTransport{next: transport}
			cleanup, err := client(in.Endpoint, in.Root, recorder)
			if err != nil {
				t.Fatal(err)
			}
			lost := &ambiguousDeleteTransport{next: recorder, forward: forward}
			scoped, err := client(in.Endpoint, in.Root, lost)
			if err != nil {
				t.Fatal(err)
			}
			var key string
			err = probe(cleanup, "bronze/", func(p *probeObject) error {
				key = p.key
				if err := p.create(ctx, root); err != nil {
					return err
				}
				return failureIf("writer layer delete", p.remove(ctx, scoped))
			})
			if err == nil || !strings.Contains(err.Error(), "inspect before retrying") || !strings.Contains(err.Error(), key) {
				t.Errorf("missing inspect-before-retry and possible orphan key: %v", err)
			}
			if lost.count.Load() != 1 || recorder.count.Load() != boolCount(forward) {
				t.Errorf("unexpected deletes: scoped=%d forwarded or cleanup=%d", lost.count.Load(), recorder.count.Load())
			}
			_, statErr := root.StatObject(ctx, bucket, key, minio.StatObjectOptions{})
			if !forward && statErr != nil {
				t.Errorf("possible orphan removed: %v", statErr)
			}
			if forward && minio.ToErrorResponse(statErr).Code != "NoSuchKey" {
				t.Errorf("forwarded delete was not applied: %v", statErr)
			}
		})
	}
}

func boolCount(value bool) int32 {
	if value {
		return 1
	}
	return 0
}

func TestProbeDeleteRequiresCreationAndRunsOnce(t *testing.T) {
	in, root, _ := lab(t)
	ctx := context.Background()
	if err := root.MakeBucket(ctx, bucket, minio.MakeBucketOptions{Region: "us-east-1"}); err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM([]byte(in.CA))
	recorder := &deleteRecordingTransport{next: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}}}
	scoped, err := client(in.Endpoint, in.Root, recorder)
	if err != nil {
		t.Fatal(err)
	}
	err = probe(scoped, "bronze/", func(p *probeObject) error {
		if p.remove(ctx, scoped) == nil {
			t.Error("uncreated probe deletion was permitted")
		}
		if err := p.create(ctx, root); err != nil {
			return err
		}
		if err := p.remove(ctx, scoped); err != nil {
			return err
		}
		if p.remove(ctx, scoped) == nil {
			t.Error("second probe deletion was permitted")
		}
		return nil
	})
	if err != nil || recorder.count.Load() != 1 {
		t.Fatalf("delete or cleanup: err=%v requests=%d", err, recorder.count.Load())
	}
}

func TestProbeReportsSwallowedDeleteFailure(t *testing.T) {
	in, root, _ := lab(t)
	ctx := context.Background()
	if err := root.MakeBucket(ctx, bucket, minio.MakeBucketOptions{Region: "us-east-1"}); err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM([]byte(in.CA))
	lost := &ambiguousDeleteTransport{next: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}}}
	scoped, err := client(in.Endpoint, in.Root, lost)
	if err != nil {
		t.Fatal(err)
	}
	var key string
	err = probe(root, "bronze/", func(p *probeObject) error {
		key = p.key
		if err := p.create(ctx, root); err != nil {
			return err
		}
		_ = p.remove(ctx, scoped)
		return nil
	})
	if err == nil || !strings.Contains(err.Error(), key) || !strings.Contains(err.Error(), "inspect before retrying") {
		t.Fatalf("swallowed delete failure not reported: %v", err)
	}
	if _, err := root.StatObject(ctx, bucket, key, minio.StatObjectOptions{}); err != nil {
		t.Fatalf("possible orphan removed: %v", err)
	}
}

type losePutResponseTransport struct {
	next        http.RoundTripper
	count       atomic.Int32
	denyRetries bool
}

func (tr *losePutResponseTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Method == http.MethodPut && strings.Contains(req.URL.Path, "__permission_probe_") {
		if tr.count.Add(1) == 1 {
			resp, err := tr.next.RoundTrip(req)
			if err != nil {
				return resp, err
			}
			if resp.StatusCode != http.StatusOK {
				return resp, nil
			}
			resp.Body.Close()
			return nil, fmt.Errorf("injected lost response after accepted write")
		}
		if tr.denyRetries {
			body := `<Error><Code>AccessDenied</Code><Message>injected</Message></Error>`
			return &http.Response{StatusCode: http.StatusForbidden, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body)), Request: req}, nil
		}
	}
	return tr.next.RoundTrip(req)
}

func TestProbeAmbiguousWriteIsPreserved(t *testing.T) {
	in, root, _ := lab(t)
	ctx := context.Background()
	if err := root.MakeBucket(ctx, bucket, minio.MakeBucketOptions{Region: "us-east-1"}); err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM([]byte(in.CA))
	transport := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}}
	for _, retries := range []int{1, 2} {
		t.Run(fmt.Sprint(retries), func(t *testing.T) {
			lost := &losePutResponseTransport{next: transport}
			writer, err := minio.New(in.Endpoint, &minio.Options{
				Creds: credentials.NewStaticV4(in.Root.Access, in.Root.Secret, ""), Secure: true,
				Region: "us-east-1", Transport: lost, MaxRetries: retries,
			})
			if err != nil {
				t.Fatal(err)
			}
			var key string
			err = probe(root, "bronze/", func(p *probeObject) error {
				key = p.key
				return failureIf("write probe", p.create(ctx, writer))
			})
			if err == nil || !strings.Contains(err.Error(), "inspect before retrying") {
				t.Fatalf("ambiguous write not reported: %v", err)
			}
			if int(lost.count.Load()) != retries {
				t.Fatalf("expected %d write attempts, got %d", retries, lost.count.Load())
			}
			info, statErr := root.StatObject(ctx, bucket, key, minio.StatObjectOptions{})
			if statErr != nil || info.Size != 1 {
				t.Fatalf("possibly accepted probe was deleted: size=%d err=%v", info.Size, statErr)
			}
			if err := root.RemoveObject(ctx, bucket, key, minio.RemoveObjectOptions{}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestProbeDoesNotRetryAndMisclassifyLostWrite(t *testing.T) {
	in, root, _ := lab(t)
	ctx := context.Background()
	if err := root.MakeBucket(ctx, bucket, minio.MakeBucketOptions{Region: "us-east-1"}); err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM([]byte(in.CA))
	transport := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}}
	lost := &losePutResponseTransport{next: transport, denyRetries: true}
	scoped, err := client(in.Endpoint, in.Root, lost)
	if err != nil {
		t.Fatal(err)
	}
	var key string
	err = probe(root, "staging/", func(p *probeObject) error {
		key = p.key
		return denied("staging write", p.create(ctx, scoped))
	})
	if err == nil || !strings.Contains(err.Error(), "inspect before retrying") || lost.count.Load() != 1 {
		t.Fatalf("lost response was hidden: err=%v attempts=%d", err, lost.count.Load())
	}
	if _, err := root.StatObject(ctx, bucket, key, minio.StatObjectOptions{}); err != nil {
		t.Fatalf("ambiguous object was not preserved: %v", err)
	}
}

func TestStagingBoundaryAndCleanup(t *testing.T) {
	for _, role := range []string{"reader", "writer", "reset"} {
		for _, action := range []string{"s3:PutObject", "s3:DeleteObject"} {
			t.Run(role+"/"+action, func(t *testing.T) {
				in, root, _ := lab(t)
				addPermission(t, &in, role, action, "arn:aws:s3:::fabric-inventory-demo/staging/*")
				code, output := invoke(t, in, "--confirm")
				buckets, err := root.ListBuckets(context.Background())
				if err != nil || len(buckets) != 0 || code == 0 || !strings.Contains(output, "identity or policy") {
					t.Fatalf("exit %d: %s", code, output)
				}
			})
		}
	}
}

func TestLayerDeleteFailurePreservesPossibleOrphan(t *testing.T) {
	in, root, _ := lab(t)
	ctx := context.Background()
	if err := root.MakeBucket(ctx, bucket, minio.MakeBucketOptions{Region: "us-east-1"}); err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM([]byte(in.CA))
	transport := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}}
	broken, err := client(in.Endpoint, in.Root, failDeleteTransport{transport})
	if err != nil {
		t.Fatal(err)
	}
	var key string
	err = probe(root, "bronze/", func(p *probeObject) error {
		key = p.key
		if err := p.create(ctx, root); err != nil {
			return err
		}
		return failureIf("writer layer delete", p.remove(ctx, broken))
	})
	if err == nil || !strings.Contains(err.Error(), "writer layer delete") || !strings.Contains(err.Error(), "inspect before retrying") {
		t.Fatalf("expected delete failure: %v", err)
	}
	if _, err := root.StatObject(ctx, bucket, key, minio.StatObjectOptions{}); err != nil {
		t.Fatalf("possible orphan removed: %v", err)
	}
}

type failDeleteTransport struct{ next http.RoundTripper }

func (tr failDeleteTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Method == http.MethodDelete {
		return nil, fmt.Errorf("injected cleanup failure")
	}
	return tr.next.RoundTrip(req)
}

func TestCleanupFailureIsReported(t *testing.T) {
	in, root, _ := lab(t)
	ctx := context.Background()
	if err := root.MakeBucket(ctx, bucket, minio.MakeBucketOptions{Region: "us-east-1"}); err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM([]byte(in.CA))
	transport := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}}
	broken, err := client(in.Endpoint, in.Root, failDeleteTransport{transport})
	if err != nil {
		t.Fatal(err)
	}
	var key string
	err = probe(broken, "staging/", func(p *probeObject) error {
		key = p.key
		if err := p.create(ctx, root); err != nil {
			return err
		}
		return fmt.Errorf("injected probe failure")
	})
	if err == nil || !strings.Contains(err.Error(), "cleanup disposable probe") || !strings.Contains(err.Error(), "injected probe failure") || !strings.Contains(err.Error(), "inspect before retrying") || !strings.Contains(err.Error(), key) {
		t.Fatalf("missing original or cleanup error: %v", err)
	}
	for item := range root.ListObjects(ctx, bucket, minio.ListObjectsOptions{Recursive: true}) {
		if item.Err != nil {
			t.Fatal(item.Err)
		}
		if err := root.RemoveObject(ctx, bucket, item.Key, minio.RemoveObjectOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	noProbes(t, root)
}

func TestSeedValidation(t *testing.T) {
	seeds := syntheticSeeds()
	if err := validateSeeds(seeds); err != nil {
		t.Fatalf("valid synthetic data rejected: %v", err)
	}
	key := "staging/inventory_stock_20261116_000000_001.csv"
	for name, value := range map[string]string{
		"arbitrary": "not csv or a known fixture",
		"header":    strings.Replace(seeds[key], "site_id", "secret_id", 1),
		"duplicate": strings.Replace(seeds[key], "SKU 1", "other sku", 1),
		"missing":   strings.TrimSuffix(seeds[key], "\n")[:100],
	} {
		t.Run(name, func(t *testing.T) {
			mutated := syntheticSeeds()
			mutated[key] = value
			if validateSeeds(mutated) == nil {
				t.Fatal("invalid seed accepted")
			}
		})
	}
	mutated := syntheticSeeds()
	second := "staging/inventory_stock_20261116_000000_002.csv"
	mutated[second] = strings.Replace(mutated[second], "not-a-quantity", "0", 1)
	if validateSeeds(mutated) == nil {
		t.Fatal("missing malformed-quantity fixture accepted")
	}
	mutated = syntheticSeeds()
	mutated["staging/inventory_stock_20260231_000000_001.csv"] = mutated[key]
	delete(mutated, key)
	if validateSeeds(mutated) == nil {
		t.Fatal("inconsistent or invalid snapshot dates accepted")
	}
}

func TestInvalidSeedFailsBeforeCreation(t *testing.T) {
	in, root, _ := lab(t)
	in.Seeds["staging/inventory_stock_20261116_000000_001.csv"] = "not csv or a known fixture"
	code, output := invoke(t, in, "--confirm")
	buckets, err := root.ListBuckets(context.Background())
	if err != nil || code == 0 || len(buckets) != 0 {
		t.Fatalf("exit %d buckets %d error %v: %s", code, len(buckets), err, output)
	}
}

func TestPolicyTemplatesAndTargetedGrants(t *testing.T) {
	in := request{Endpoint: "localhost:9000", CA: "ca", Root: identity{"root-access", "root-secret"}, Users: map[string]identity{}, Policies: map[string]json.RawMessage{}, Seeds: syntheticSeeds()}
	for _, role := range []string{"reader", "writer", "reset"} {
		in.Users[role] = identity{role + "-access", role + "-secret"}
		policy, err := os.ReadFile(role + "-policy.json")
		if err != nil {
			t.Fatal(err)
		}
		in.Policies[role] = policy
	}
	if err := validate(in); err != nil {
		t.Fatalf("repository policies rejected: %v", err)
	}
	for _, role := range []string{"reader", "writer", "reset"} {
		actions := []string{"s3:PutObject", "s3:DeleteObject"}
		if role != "reader" {
			actions = append(actions, "s3:GetObject")
		}
		for _, action := range actions {
			t.Run(role+"/"+action, func(t *testing.T) {
				copyInput := in
				copyInput.Policies = map[string]json.RawMessage{}
				for name, policy := range in.Policies {
					copyInput.Policies[name] = policy
				}
				addPermission(t, &copyInput, role, action, "arn:aws:s3:::fabric-inventory-demo/staging/inventory_stock_20261116_000000_001.csv")
				if err := validate(copyInput); err == nil || !strings.Contains(err.Error(), "identity or policy") {
					t.Fatalf("targeted grant accepted: %v", err)
				}
			})
		}
	}
}

func TestCredentialsCannotBePersistedInSeeds(t *testing.T) {
	in := request{Endpoint: "localhost:9000", CA: "ca", Root: identity{"root-access", "root-secret"}, Users: map[string]identity{}, Policies: map[string]json.RawMessage{}, Seeds: syntheticSeeds()}
	for _, role := range []string{"reader", "writer", "reset"} {
		in.Users[role] = identity{role + "-access", role + "-secret"}
		in.Policies[role] = testPolicies[role]
	}
	values := []string{in.Root.Access, in.Root.Secret}
	for _, role := range []string{"reader", "writer", "reset"} {
		values = append(values, in.Users[role].Access, in.Users[role].Secret)
	}
	for _, value := range values {
		t.Run(value, func(t *testing.T) {
			copyInput := in
			copyInput.Seeds = syntheticSeeds()
			key := "staging/inventory_stock_20261116_000000_001.csv"
			copyInput.Seeds[key] = strings.ReplaceAll(copyInput.Seeds[key], "Site 1", "prefix "+value+" suffix")
			if err := validateSeeds(copyInput.Seeds); err != nil {
				t.Fatalf("fixture is not otherwise valid: %v", err)
			}
			if err := validate(copyInput); err == nil || !strings.Contains(err.Error(), "seed input contains a credential") {
				t.Fatalf("credential accepted: %v", err)
			}
		})
	}
	t.Run("csv escaped credential", func(t *testing.T) {
		copyInput := in
		copyInput.Root.Secret = `secret"quoted`
		copyInput.Seeds = syntheticSeeds()
		key := "staging/inventory_stock_20261116_000000_001.csv"
		copyInput.Seeds[key] = strings.ReplaceAll(copyInput.Seeds[key], "Site 1", `"secret""quoted"`)
		if err := validateSeeds(copyInput.Seeds); err != nil {
			t.Fatalf("fixture is not otherwise valid: %v", err)
		}
		if err := validate(copyInput); err == nil || !strings.Contains(err.Error(), "seed input contains a credential") {
			t.Fatalf("escaped credential accepted: %v", err)
		}
	})
}

func TestCustomPolicyPreflightPreservesServer(t *testing.T) {
	in, root, admin := lab(t)
	ctx := context.Background()
	policy := json.RawMessage(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:ListBucket"],"Resource":["arn:aws:s3:::example"]}]}`)
	if err := admin.AddCannedPolicy(ctx, "preexisting-custom", policy); err != nil {
		t.Fatal(err)
	}
	before, err := admin.ListCannedPolicies(ctx)
	if err != nil {
		t.Fatal(err)
	}
	code, output := invoke(t, in, "--confirm")
	after, err := admin.ListCannedPolicies(ctx)
	if err != nil {
		t.Fatal(err)
	}
	buckets, err := root.ListBuckets(ctx)
	if err != nil || code != 1 || len(buckets) != 0 || !strings.Contains(output, "custom policies") || !bytes.Equal(before["preexisting-custom"], after["preexisting-custom"]) {
		t.Fatalf("policy preflight exit=%d buckets=%d error=%v output=%s", code, len(buckets), err, output)
	}
}

func TestModifiedBuiltinPolicyPreflight(t *testing.T) {
	in, root, admin := lab(t)
	ctx := context.Background()
	policy := json.RawMessage(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:ListBucket"],"Resource":["arn:aws:s3:::example"]}]}`)
	if err := admin.AddCannedPolicy(ctx, "readonly", policy); err != nil {
		t.Fatal(err)
	}
	code, output := invoke(t, in, "--confirm")
	buckets, err := root.ListBuckets(ctx)
	if err != nil || code != 1 || len(buckets) != 0 || !strings.Contains(output, "modified or custom policies") {
		t.Fatalf("modified builtin preflight exit=%d buckets=%d error=%v output=%s", code, len(buckets), err, output)
	}
}

func TestSeedCredentialPreflight(t *testing.T) {
	in, root, _ := lab(t)
	key := "staging/inventory_stock_20261116_000000_001.csv"
	in.Seeds[key] = strings.ReplaceAll(in.Seeds[key], "Site 1", in.Root.Secret)
	code, output := invoke(t, in, "--confirm")
	buckets, err := root.ListBuckets(context.Background())
	if err != nil || code != 1 || len(buckets) != 0 || !strings.Contains(output, "seed input contains a credential") || strings.Contains(output, in.Root.Secret) {
		t.Fatalf("seed preflight exit=%d buckets=%d error=%v", code, len(buckets), err)
	}
}

func TestTargetedGrantPreflight(t *testing.T) {
	in, root, admin := lab(t)
	addPermission(t, &in, "writer", "s3:DeleteObject", "arn:aws:s3:::fabric-inventory-demo/staging/inventory_stock_20261116_000000_001.csv")
	code, output := invoke(t, in, "--confirm")
	buckets, err := root.ListBuckets(context.Background())
	users, usersErr := admin.ListUsers(context.Background())
	if err != nil || usersErr != nil || code != 1 || len(buckets) != 0 || len(users) != 0 || !strings.Contains(output, "identity or policy") {
		t.Fatalf("grant preflight exit=%d buckets=%d users=%d errors=%v,%v output=%s", code, len(buckets), len(users), err, usersErr, output)
	}
}

func TestGeneratedFixtures(t *testing.T) {
	dir := os.Getenv("INVENTORY_FIXTURES")
	if dir == "" {
		t.Skip("set INVENTORY_FIXTURES to the generated synthetic fixture directory")
	}
	seeds := map[string]string{}
	for _, file := range []string{"inventory_stock_20260901_000000_001.csv", "inventory_stock_20260901_000000_002.csv"} {
		data, err := os.ReadFile(filepath.Join(dir, file))
		if err != nil {
			t.Fatal(err)
		}
		seeds["staging/"+file] = string(data)
	}
	if err := validateSeeds(seeds); err != nil {
		t.Fatal(err)
	}
}

func TestWrongCAAndPartialRetry(t *testing.T) {
	t.Run("wrong CA", func(t *testing.T) {
		in, root, _ := lab(t)
		key, err := rsa.GenerateKey(rand.Reader, 2048)
		if err != nil {
			t.Fatal(err)
		}
		cert := &x509.Certificate{SerialNumber: big.NewInt(2), NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
		der, err := x509.CreateCertificate(rand.Reader, cert, cert, &key.PublicKey, key)
		if err != nil {
			t.Fatal(err)
		}
		in.CA = string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
		code, output := invoke(t, in, "--confirm")
		buckets, err := root.ListBuckets(context.Background())
		if err != nil || code == 0 || len(buckets) != 0 {
			t.Fatalf("exit %d buckets %d error %v: %s", code, len(buckets), err, output)
		}
	})
	t.Run("partial failure", func(t *testing.T) {
		in, root, _ := lab(t)
		roots := x509.NewCertPool()
		roots.AppendCertsFromPEM([]byte(in.CA))
		transport := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}}
		runErr := runWithTransport(in, failLayerTransport{transport})
		buckets, err := root.ListBuckets(context.Background())
		if err != nil || runErr == nil || !strings.Contains(runErr.Error(), "create layer marker") || len(buckets) != 1 {
			t.Fatalf("run error %v buckets %d list error %v", runErr, len(buckets), err)
		}
		code, output := invoke(t, in, "--confirm")
		if code == 0 || !strings.Contains(output, "already exists") {
			t.Fatalf("retry exit %d: %s", code, output)
		}
	})
}

type failLayerTransport struct{ next http.RoundTripper }

func (tr failLayerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Method == http.MethodPut && strings.HasSuffix(req.URL.Path, "/bronze/") {
		return nil, fmt.Errorf("injected marker failure")
	}
	return tr.next.RoundTrip(req)
}

func TestServiceAccountCannotActAsCleanRoot(t *testing.T) {
	in, root, admin := lab(t)
	user := identity{Access: randomValue()[:16], Secret: randomValue()}
	if _, err := admin.AddServiceAccount(context.Background(), madmin.AddServiceAccountReq{AccessKey: user.Access, SecretKey: user.Secret}); err != nil {
		t.Fatal(err)
	}
	in.Root = user
	code, output := invoke(t, in, "--confirm")
	buckets, err := root.ListBuckets(context.Background())
	if err != nil || code == 0 || len(buckets) != 0 {
		t.Fatalf("service account as root: exit %d buckets %d error %v: %s", code, len(buckets), err, output)
	}
	t.Logf("service account as root was rejected: %s", output)
}

type failInspectionTransport struct{ next http.RoundTripper }

func (tr failInspectionTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if strings.HasSuffix(req.URL.Path, "/list-service-accounts") {
		return &http.Response{StatusCode: http.StatusForbidden, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(`{"Code":"AccessDenied","Message":"denied"}`)), Request: req}, nil
	}
	return tr.next.RoundTrip(req)
}

func TestUnavailableServiceAccountInspectionFailsClosed(t *testing.T) {
	in, root, _ := lab(t)
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM([]byte(in.CA))
	transport := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}}
	runErr := runWithTransport(in, failInspectionTransport{transport})
	buckets, err := root.ListBuckets(context.Background())
	if err != nil || runErr == nil || len(buckets) != 0 || !strings.Contains(runErr.Error(), "inspect root service accounts") {
		t.Fatalf("run error %v buckets %d list error %v", runErr, len(buckets), err)
	}
}

func TestDeltaFirstWriteAndMultipart(t *testing.T) {
	python := os.Getenv("DELTA_TEST_PYTHON")
	if python == "" {
		t.Skip("set DELTA_TEST_PYTHON to a Python with deltalake 1.6.3 and pyarrow")
	}

	in, root, _ := lab(t)
	code, output := invoke(t, in, "--confirm")
	if code != 0 {
		t.Fatalf("setup exit %d: %s", code, output)
	}
	path := t.TempDir()
	ca, err := filepath.Abs(filepath.Join(path, "ca.pem"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(ca, []byte(in.CA), 0600); err != nil {
		t.Fatal(err)
	}
	const script = `
import os
import pyarrow as pa
import deltalake
from deltalake import DeltaTable, write_deltalake, CommitProperties
assert deltalake.__version__ == "1.6.3"
options = {
    "AWS_ACCESS_KEY_ID": os.environ["TEST_ACCESS"],
    "AWS_SECRET_ACCESS_KEY": os.environ["TEST_SECRET"],
    "AWS_REGION": "us-east-1",
    "AWS_ENDPOINT_URL": "https://" + os.environ["TEST_ENDPOINT"],
    "AWS_CONDITIONAL_PUT": "etag",
    "AWS_S3_ALLOW_UNSAFE_RENAME": "false",
    "AWS_VIRTUAL_HOSTED_STYLE_REQUEST": "false",
    "AWS_ALLOW_HTTP": "false",
}
uri = "s3://fabric-inventory-demo/bronze/first-write"
table = pa.table({"site_id": list(range(146)), "value": ["synthetic"] * 146})
write_deltalake(uri, table, mode="error", storage_options=options,
                commit_properties=CommitProperties(max_commit_retries=0))
read = DeltaTable(uri, storage_options=options)
assert read.version() == 0 and read.to_pyarrow_table().num_rows == 146
for version in (1, 2):
    write_deltalake(uri, table, mode="overwrite", storage_options=options,
                    commit_properties=CommitProperties(max_commit_retries=0))
    read = DeltaTable(uri, storage_options=options)
    assert read.version() == version and read.to_pyarrow_table().num_rows == 146
print("Delta-rs 1.6.3 initial write and two replays: 146 rows")
`
	cmd := exec.Command(python, "-c", script)
	cmd.Env = append(os.Environ(), "TEST_ACCESS="+in.Users["writer"].Access, "TEST_SECRET="+in.Users["writer"].Secret, "TEST_ENDPOINT="+in.Endpoint, "SSL_CERT_FILE="+ca, "AWS_CA_BUNDLE="+ca, "NO_PROXY=127.0.0.1,localhost")
	outputBytes, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("Delta-rs first-write failed: %v: %s", err, outputBytes)
	}
	t.Log(strings.TrimSpace(string(outputBytes)))
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM([]byte(in.CA))
	transport := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}}
	writer, err := client(in.Endpoint, in.Users["writer"], transport)
	if err != nil {
		t.Fatal(err)
	}
	core := minio.Core{Client: writer}
	ctx := context.Background()
	id, err := core.NewMultipartUpload(ctx, bucket, "bronze/multipart-test", minio.PutObjectOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := (minio.Core{Client: root}).AbortMultipartUpload(ctx, bucket, "bronze/multipart-test", id); err != nil {
			t.Errorf("root multipart cleanup: %v", err)
		}
	}()
	_, partsErr := core.ListObjectParts(ctx, bucket, "bronze/multipart-test", id, 0, 100)
	abortErr := core.AbortMultipartUpload(ctx, bucket, "bronze/multipart-test", id)
	var listErr error
	for item := range writer.ListIncompleteUploads(ctx, bucket, "bronze/", true) {
		listErr = item.Err
	}
	for _, got := range []error{partsErr, abortErr, listErr} {
		if minio.ToErrorResponse(got).Code != "AccessDenied" {
			t.Fatalf("expected multipart recovery denial: %v", got)
		}
	}
	t.Log("multipart initiation allowed; list parts, abort and list uploads denied")
}

func TestDeltaMultipartFailureReplay(t *testing.T) {
	python := os.Getenv("DELTA_TEST_PYTHON")
	if python == "" {
		t.Skip("set DELTA_TEST_PYTHON to a Python with deltalake 1.6.3 and pyarrow")
	}
	in, root, _ := lab(t)
	code, output := invoke(t, in, "--confirm")
	if code != 0 {
		t.Fatalf("setup exit %d: %s", code, output)
	}
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM([]byte(in.CA))
	target, err := url.Parse("https://" + in.Endpoint)
	if err != nil {
		t.Fatal(err)
	}
	proxy := httputil.NewSingleHostReverseProxy(target)
	proxy.Transport = &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}}
	var failed, aborts, parts atomic.Int32
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		query := r.URL.Query()
		if query.Has("uploadId") && r.Method == http.MethodDelete {
			aborts.Add(1)
		}
		if query.Has("uploadId") && query.Has("partNumber") && r.Method == http.MethodPut {
			parts.Add(1)
			if failed.CompareAndSwap(0, 1) {
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(http.StatusForbidden)
				fmt.Fprint(w, `<Error><Code>AccessDenied</Code><Message>injected</Message></Error>`)
				return
			}
		}
		proxy.ServeHTTP(w, r)
	}))
	caKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	caCert := &x509.Certificate{SerialNumber: big.NewInt(3), NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	caDER, err := x509.CreateCertificate(rand.Reader, caCert, caCert, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	leafKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	leaf := &x509.Certificate{SerialNumber: big.NewInt(4), NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}, KeyUsage: x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	leafDER, err := x509.CreateCertificate(rand.Reader, leaf, caCert, &leafKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	server.TLS = &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{leafDER}, PrivateKey: leafKey}}, MinVersion: tls.VersionTLS12}
	server.StartTLS()
	defer server.Close()
	path := t.TempDir()
	ca, err := filepath.Abs(filepath.Join(path, "ca.pem"))
	if err != nil {
		t.Fatal(err)
	}
	proxyCA := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
	if err := os.WriteFile(ca, append([]byte(in.CA), proxyCA...), 0600); err != nil {
		t.Fatal(err)
	}
	const script = `
import os
import pyarrow as pa
from deltalake import DeltaTable, write_deltalake, CommitProperties
options = {
    "AWS_ACCESS_KEY_ID": os.environ["TEST_ACCESS"],
    "AWS_SECRET_ACCESS_KEY": os.environ["TEST_SECRET"],
    "AWS_REGION": "us-east-1",
    "AWS_ENDPOINT_URL": os.environ["TEST_ENDPOINT"],
    "AWS_CONDITIONAL_PUT": "etag",
    "AWS_S3_ALLOW_UNSAFE_RENAME": "false",
    "AWS_VIRTUAL_HOSTED_STYLE_REQUEST": "false",
    "AWS_ALLOW_HTTP": "false",
}
uri = "s3://fabric-inventory-demo/bronze/multipart-replay"
table = pa.table({"value": [os.urandom(24 * 1024 * 1024)]})
try:
    write_deltalake(uri, table, mode="error", storage_options=options,
                    commit_properties=CommitProperties(max_commit_retries=0))
except Exception:
    pass
else:
    raise AssertionError("injected multipart failure was not observed")
write_deltalake(uri, table, mode="error", storage_options=options,
                commit_properties=CommitProperties(max_commit_retries=0))
assert DeltaTable(uri, storage_options=options).to_pyarrow_table().num_rows == 1
print("failed multipart write replayed successfully")
`
	cmd := exec.Command(python, "-c", script)
	cmd.Env = append(os.Environ(), "TEST_ACCESS="+in.Users["writer"].Access, "TEST_SECRET="+in.Users["writer"].Secret, "TEST_ENDPOINT="+server.URL, "SSL_CERT_FILE="+ca, "AWS_CA_BUNDLE="+ca, "NO_PROXY=127.0.0.1,localhost")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("multipart failure/replay: %v: %s", err, out)
	}
	if failed.Load() != 1 || parts.Load() < 2 {
		t.Fatalf("multipart injection did not execute: failed=%d parts=%d", failed.Load(), parts.Load())
	}
	uploads, err := (minio.Core{Client: root}).ListMultipartUploads(context.Background(), bucket, "", "", "", "", 100)
	if err != nil {
		t.Fatal(err)
	}
	incomplete := len(uploads.Uploads)
	for _, upload := range uploads.Uploads {
		t.Logf("incomplete upload key=%s", upload.Key)
	}
	if aborts.Load() != 0 || incomplete == 0 {
		t.Fatalf("unexpected recovery behavior: aborts=%d incomplete=%d", aborts.Load(), incomplete)
	}
	t.Logf("%s; multipart parts=%d, abort requests=%d, incomplete uploads=%d", strings.TrimSpace(string(out)), parts.Load(), aborts.Load(), incomplete)
}
