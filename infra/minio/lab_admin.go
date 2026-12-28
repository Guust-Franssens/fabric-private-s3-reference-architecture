// Configure a new dedicated MinIO bucket using credentials received on stdin.
package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"reflect"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/minio/madmin-go/v3"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
)

const bucket = "fabric-inventory-demo"

// Exact policy templates keep untrusted input from granting access to a specific
// key that random permission probes cannot cover. Whitespace is insignificant.
var allowedPolicies = map[string]string{
	"reader": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:GetBucketLocation","s3:ListBucket"],"Resource":["arn:aws:s3:::fabric-inventory-demo"]},{"Effect":"Allow","Action":["s3:GetObject"],"Resource":["arn:aws:s3:::fabric-inventory-demo/staging","arn:aws:s3:::fabric-inventory-demo/staging/*","arn:aws:s3:::fabric-inventory-demo/bronze","arn:aws:s3:::fabric-inventory-demo/bronze/*","arn:aws:s3:::fabric-inventory-demo/silver","arn:aws:s3:::fabric-inventory-demo/silver/*","arn:aws:s3:::fabric-inventory-demo/gold","arn:aws:s3:::fabric-inventory-demo/gold/*","arn:aws:s3:::fabric-inventory-demo/iceberg","arn:aws:s3:::fabric-inventory-demo/iceberg/*"]}]}`,
	"writer": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:GetBucketLocation"],"Resource":["arn:aws:s3:::fabric-inventory-demo"]},{"Effect":"Allow","Action":["s3:ListBucket"],"Resource":["arn:aws:s3:::fabric-inventory-demo"],"Condition":{"StringLike":{"s3:prefix":["bronze","bronze/*","silver","silver/*","gold","gold/*"]}}},{"Effect":"Allow","Action":["s3:GetObject","s3:PutObject","s3:DeleteObject"],"Resource":["arn:aws:s3:::fabric-inventory-demo/bronze/*","arn:aws:s3:::fabric-inventory-demo/silver/*","arn:aws:s3:::fabric-inventory-demo/gold/*"]}]}`,
	"reset":  `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:GetBucketVersioning"],"Resource":["arn:aws:s3:::fabric-inventory-demo"]},{"Effect":"Allow","Action":["s3:ListBucket"],"Resource":["arn:aws:s3:::fabric-inventory-demo"],"Condition":{"StringLike":{"s3:prefix":["bronze","bronze/*","silver","silver/*","gold","gold/*","iceberg","iceberg/*"]}}},{"Effect":"Allow","Action":["s3:PutObject","s3:DeleteObject"],"Resource":["arn:aws:s3:::fabric-inventory-demo/bronze/*","arn:aws:s3:::fabric-inventory-demo/silver/*","arn:aws:s3:::fabric-inventory-demo/gold/*"]}]}`,
}

const defaultPolicies = `{"consoleAdmin":{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["admin:*"]},{"Effect":"Allow","Action":["kms:*"]},{"Effect":"Allow","Action":["s3:*"],"Resource":["arn:aws:s3:::*"]}]},"diagnostics":{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["admin:Profiling","admin:ServerTrace","admin:ConsoleLog","admin:ServerInfo","admin:TopLocksInfo","admin:OBDInfo","admin:BandwidthMonitor","admin:Prometheus"],"Resource":["arn:aws:s3:::*"]}]},"readonly":{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:GetBucketLocation","s3:GetObject"],"Resource":["arn:aws:s3:::*"]}]},"readwrite":{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:*"],"Resource":["arn:aws:s3:::*"]}]},"writeonly":{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:PutObject"],"Resource":["arn:aws:s3:::*"]}]}}`

type identity struct {
	Access string `json:"access_key"`
	Secret string `json:"secret_key"`
}

type request struct {
	Endpoint string                     `json:"endpoint"`
	CA       string                     `json:"ca_pem"`
	Root     identity                   `json:"root"`
	Users    map[string]identity        `json:"users"`
	Policies map[string]json.RawMessage `json:"policies"`
	Seeds    map[string]string          `json:"seeds"`
}

var rawFields = []string{
	"snapshot_date_id", "snapshot_date", "site_id", "product_id", "on_hand_units",
	"daily_demand_units", "lead_time_days", "safety_stock_units", "target_stock_units",
	"site_name", "region_name", "sku_code", "product_name", "family_name", "unit_name",
}

// The generator produces 144 site/product pairs, plus one duplicate and one malformed quantity.
func validateSeeds(seeds map[string]string) error {
	invalid := errors.New("invalid synthetic seed input")
	keys := make([]string, 0, len(seeds))
	for key := range seeds {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	if len(keys) != 2 {
		return invalid
	}
	pattern := regexp.MustCompile(`^staging/inventory_stock_([0-9]{8})_000000_00([12])\.csv$`)
	first := pattern.FindStringSubmatch(keys[0])
	second := pattern.FindStringSubmatch(keys[1])
	if len(first) != 3 || len(second) != 3 || first[1] != second[1] || first[2] != "1" || second[2] != "2" {
		return invalid
	}
	day, err := time.Parse("20060102", first[1])
	if err != nil || day.Year() < 1 {
		return invalid
	}
	pairs := map[string][]string{}
	sites := map[string]string{}
	products := map[string]string{}
	skus := map[string]string{}
	var duplicate, malformed []string
	for fileIndex, key := range keys {
		body := seeds[key]
		if !utf8.ValidString(body) || strings.ContainsRune(body, 0) {
			return invalid
		}
		reader := csv.NewReader(strings.NewReader(body))
		rows, err := reader.ReadAll()
		if err != nil || len(rows) != 74 || strings.Join(rows[0], "\x00") != strings.Join(rawFields, "\x00") {
			return invalid
		}
		for rowIndex, row := range rows[1:] {
			if row[0] != first[1] || row[1] != day.Format("2006-01-02") {
				return invalid
			}
			site, e1 := strconv.Atoi(row[2])
			product, e2 := strconv.Atoi(row[3])
			if e1 != nil || e2 != nil || strconv.Itoa(site) != row[2] || strconv.Itoa(product) != row[3] ||
				site < 1+3*fileIndex || site > 3+3*fileIndex || product < 1 || product > 24 {
				return invalid
			}
			for i := 4; i <= 8; i++ {
				if fileIndex == 1 && rowIndex == 72 && i == 4 && row[i] == "not-a-quantity" {
					continue
				}
				n, err := strconv.ParseUint(row[i], 10, 32)
				if err != nil || n > 1_000_000_000 || strconv.FormatUint(n, 10) != row[i] {
					return invalid
				}
			}
			for _, value := range row[9:] {
				if strings.TrimSpace(value) == "" || strings.ContainsAny(value, "\r\n") {
					return invalid
				}
			}
			siteLabels := strings.Join(row[9:11], "\x00")
			productLabels := strings.Join(row[11:15], "\x00")
			if old, ok := sites[row[2]]; ok && old != siteLabels {
				return invalid
			}
			if old, ok := products[row[3]]; ok && old != productLabels {
				return invalid
			}
			if old, ok := skus[row[11]]; ok && old != row[3] {
				return invalid
			}
			sites[row[2]], products[row[3]], skus[row[11]] = siteLabels, productLabels, row[3]
			pair := row[2] + ":" + row[3]
			if rowIndex == 72 {
				if fileIndex == 0 {
					duplicate = row
				} else {
					if row[4] != "not-a-quantity" {
						return invalid
					}
					malformed = row
				}
			} else if _, exists := pairs[pair]; exists {
				return invalid
			} else {
				pairs[pair] = row
			}
		}
	}
	if len(pairs) != 144 || len(duplicate) == 0 || len(malformed) == 0 {
		return invalid
	}
	firstRow := pairs["1:1"]
	lastRow := pairs["6:24"]
	if strings.Join(duplicate, "\x00") != strings.Join(firstRow, "\x00") {
		return invalid
	}
	for i := range malformed {
		if i != 4 && malformed[i] != lastRow[i] {
			return invalid
		}
	}
	return nil
}

func failure(stage string, err error) error {
	response := minio.ToErrorResponse(err)
	if response.StatusCode != 0 {
		return fmt.Errorf("%s: request failed (HTTP %d)", stage, response.StatusCode)
	}
	return fmt.Errorf("%s: request failed", stage)
}

func validate(input request) error {
	host, port, err := net.SplitHostPort(input.Endpoint)
	if err != nil || host == "" || port == "" || input.CA == "" {
		return errors.New("a TLS hostname, port, and trusted CA are required")
	}
	if input.Root.Access == "" || input.Root.Secret == "" || len(input.Seeds) != 2 {
		return errors.New("root credentials and exactly two seed files are required")
	}
	seen := map[string]bool{input.Root.Access: true}
	credentials := []string{input.Root.Access, input.Root.Secret}
	for _, role := range []string{"reader", "writer", "reset"} {
		user, ok := input.Users[role]
		var compact bytes.Buffer
		if !ok || user.Access == "" || user.Secret == "" || seen[user.Access] ||
			json.Compact(&compact, input.Policies[role]) != nil || compact.String() != allowedPolicies[role] {
			return fmt.Errorf("invalid or duplicate %s identity or policy", role)
		}
		seen[user.Access] = true
		credentials = append(credentials, user.Access, user.Secret)
	}
	for key, body := range input.Seeds {
		for _, credential := range credentials {
			if strings.Contains(key, credential) || strings.Contains(body, credential) {
				return errors.New("seed input contains a credential")
			}
		}
		// CSV quoting can split the raw representation of a credential.
		rows, err := csv.NewReader(strings.NewReader(body)).ReadAll()
		if err != nil {
			return errors.New("invalid synthetic seed input")
		}
		for _, row := range rows {
			for _, value := range row {
				for _, credential := range credentials {
					if strings.Contains(value, credential) {
						return errors.New("seed input contains a credential")
					}
				}
			}
		}
	}
	return validateSeeds(input.Seeds)
}

func client(endpoint string, user identity, transport http.RoundTripper) (*minio.Client, error) {
	return minio.New(endpoint, &minio.Options{
		Creds:     credentials.NewStaticV4(user.Access, user.Secret, ""),
		Secure:    true,
		Region:    "us-east-1",
		Transport: transport,
		// A later denial must not hide an earlier accepted PUT whose response was lost.
		MaxRetries: 1,
	})
}

func denied(stage string, err error) error {
	if err == nil || minio.ToErrorResponse(err).Code != "AccessDenied" {
		return fmt.Errorf("%s was not explicitly denied", stage)
	}
	return nil
}

// MinIO returns policy action and statement sets in arbitrary order.
func normalizePolicy(value any) any {
	switch value := value.(type) {
	case map[string]any:
		for key, child := range value {
			value[key] = normalizePolicy(child)
		}
	case []any:
		for i, child := range value {
			value[i] = normalizePolicy(child)
		}
		sort.Slice(value, func(i, j int) bool {
			left, _ := json.Marshal(value[i])
			right, _ := json.Marshal(value[j])
			return string(left) < string(right)
		})
	}
	return value
}

type probeObject struct {
	key             string
	attempted       bool
	created         bool
	writeErr        error
	deleteAttempted bool
	deleteErr       error
}

func (p *probeObject) create(ctx context.Context, storage *minio.Client) error {
	if p.attempted {
		return errors.New("probe creation was already attempted")
	}
	p.attempted = true
	opts := minio.PutObjectOptions{DisableMultipart: true}
	opts.SetMatchETagExcept("*")
	_, p.writeErr = storage.PutObject(ctx, bucket, p.key, strings.NewReader("x"), 1, opts)
	p.created = p.writeErr == nil
	return p.writeErr
}

func (p *probeObject) remove(ctx context.Context, storage *minio.Client) error {
	if !p.created || p.deleteAttempted {
		return errors.New("probe delete is not permitted")
	}
	p.deleteAttempted = true
	p.deleteErr = storage.RemoveObject(ctx, bucket, p.key, minio.RemoveObjectOptions{})
	return p.deleteErr
}

// Cleanup assumes exclusive control of the new bucket until the helper exits:
// an unversioned DELETE cannot protect against a later external replacement.
func probe(root *minio.Client, prefix string, action func(*probeObject) error) (result error) {
	var random [16]byte
	if _, err := rand.Read(random[:]); err != nil {
		return errors.New("cannot generate a disposable probe key")
	}
	p := &probeObject{key: prefix + "__permission_probe_" + hex.EncodeToString(random[:])}
	defer func() {
		if p.writeErr != nil && (result != nil || minio.ToErrorResponse(p.writeErr).Code != "AccessDenied") {
			result = errors.Join(result, fmt.Errorf("probe write may be incomplete; possible orphan %s; inspect before retrying", p.key))
		}
		if !p.created {
			return
		}
		if p.deleteAttempted && p.deleteErr != nil {
			response := minio.ToErrorResponse(p.deleteErr)
			if response.Code != "AccessDenied" || response.StatusCode != http.StatusForbidden {
				result = errors.Join(result, fmt.Errorf("probe delete outcome unknown; possible orphan %s; inspect before retrying", p.key))
				return
			}
		}
		// Cleanup must still run if the original operation timed out.
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if !p.deleteAttempted || p.deleteErr != nil {
			if err := root.RemoveObject(cleanupCtx, bucket, p.key, minio.RemoveObjectOptions{}); err != nil {
				result = errors.Join(result, failure("cleanup disposable probe", err),
					fmt.Errorf("possible orphan %s; inspect before retrying", p.key))
				return
			}
		}
		_, err := root.StatObject(cleanupCtx, bucket, p.key, minio.StatObjectOptions{})
		if err == nil || minio.ToErrorResponse(err).Code != "NoSuchKey" {
			result = errors.Join(result, fmt.Errorf("cleanup disposable probe could not be verified; possible orphan %s; inspect before retrying", p.key))
		}
	}()
	return action(p)
}

func stagingProbes(ctx context.Context, root, scoped *minio.Client, role string) error {
	if err := probe(root, "staging/", func(p *probeObject) error {
		err := p.create(ctx, scoped)
		return denied(role+" staging write", err)
	}); err != nil {
		return err
	}
	return probe(root, "staging/", func(p *probeObject) error {
		if err := p.create(ctx, root); err != nil {
			return failure("create disposable staging probe", err)
		}
		return denied(role+" staging delete", p.remove(ctx, scoped))
	})
}

func listLayer(ctx context.Context, storage *minio.Client, prefix string) error {
	found := false
	for item := range storage.ListObjects(ctx, bucket, minio.ListObjectsOptions{Prefix: prefix, Recursive: true}) {
		if item.Err != nil {
			return failure("list layer", item.Err)
		}
		found = found || item.Key == prefix
	}
	if !found {
		return errors.New("layer marker was not listed")
	}
	return nil
}

func run(input request) error {
	if err := validate(input); err != nil {
		return err
	}
	roots, err := x509.SystemCertPool()
	if err != nil || roots == nil {
		return errors.New("system CA pool is unavailable")
	}
	if !roots.AppendCertsFromPEM([]byte(input.CA)) {
		return errors.New("the public CA bundle is invalid")
	}
	transport := &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		TLSClientConfig: &tls.Config{
			MinVersion: tls.VersionTLS12,
			RootCAs:    roots,
		},
	}
	return runWithTransport(input, transport)
}

func runWithTransport(input request, transport http.RoundTripper) error {
	if err := validate(input); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	admin, err := madmin.NewWithOptions(input.Endpoint, &madmin.Options{
		Creds:     credentials.NewStaticV4(input.Root.Access, input.Root.Secret, ""),
		Secure:    true,
		Transport: transport,
	})
	if err != nil {
		return failure("create administrator client", err)
	}
	root, err := client(input.Endpoint, input.Root, transport)
	if err != nil {
		return failure("create storage client", err)
	}
	exists, err := root.BucketExists(ctx, bucket)
	if err != nil {
		return failure("inspect bucket", err)
	}
	if exists {
		return errors.New("the target bucket already exists; no changes were made")
	}
	existingBuckets, err := root.ListBuckets(ctx)
	if err != nil {
		return failure("inspect all buckets", err)
	}
	if len(existingBuckets) != 0 {
		return errors.New("the MinIO server is not empty; no changes were made")
	}
	users, err := admin.ListUsers(ctx)
	if err != nil {
		return failure("inspect users", err)
	}
	if len(users) != 0 {
		return errors.New("the MinIO server has existing users; no changes were made")
	}
	groups, err := admin.ListGroups(ctx)
	if err != nil {
		return failure("inspect groups", err)
	}
	if len(groups) != 0 {
		return errors.New("the MinIO server has existing groups; no changes were made")
	}
	serviceAccounts, err := admin.ListServiceAccounts(ctx, input.Root.Access)
	if err != nil {
		return failure("inspect root service accounts", err)
	}
	if len(serviceAccounts.Accounts) != 0 {
		return errors.New("the MinIO root has existing service accounts; no changes were made")
	}
	policies, err := admin.ListCannedPolicies(ctx)
	if err != nil {
		return failure("inspect policies", err)
	}
	var actual, expected any
	encoded, err := json.Marshal(policies)
	if err != nil || json.Unmarshal(encoded, &actual) != nil ||
		json.Unmarshal([]byte(defaultPolicies), &expected) != nil || !reflect.DeepEqual(normalizePolicy(actual), normalizePolicy(expected)) {
		return errors.New("the MinIO server has modified or custom policies; no changes were made")
	}
	if err = root.MakeBucket(ctx, bucket, minio.MakeBucketOptions{Region: "us-east-1"}); err != nil {
		return failure("create bucket", err)
	}
	for _, role := range []string{"reader", "writer", "reset"} {
		name := "inventory-lab-" + role
		user := input.Users[role]
		if err = admin.AddCannedPolicy(ctx, name, input.Policies[role]); err != nil {
			return failure("create "+role+" policy", err)
		}
		if err = admin.AddUser(ctx, user.Access, user.Secret); err != nil {
			return failure("create "+role+" user", err)
		}
		if _, err = admin.AttachPolicy(ctx, madmin.PolicyAssociationReq{Policies: []string{name}, User: user.Access}); err != nil {
			return failure("attach "+role+" policy", err)
		}
	}
	keys := make([]string, 0, len(input.Seeds))
	for key := range input.Seeds {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		body := input.Seeds[key]
		if _, err = root.PutObject(ctx, bucket, key, strings.NewReader(body), int64(len(body)), minio.PutObjectOptions{}); err != nil {
			return failure("upload seed", err)
		}
	}
	for _, prefix := range []string{"bronze/", "silver/", "gold/"} {
		if _, err = root.PutObject(ctx, bucket, prefix, strings.NewReader(""), 0, minio.PutObjectOptions{}); err != nil {
			return failure("create layer marker", err)
		}
	}
	reader, err := client(input.Endpoint, input.Users["reader"], transport)
	if err != nil {
		return failure("create reader client", err)
	}
	listed, err := reader.ListBuckets(ctx)
	if err != nil {
		return failure("reader bucket discovery", err)
	}
	found := false
	for _, item := range listed {
		found = found || item.Name == bucket
	}
	if !found {
		return errors.New("reader cannot discover the demo bucket")
	}
	object, err := reader.GetObject(ctx, bucket, keys[0], minio.GetObjectOptions{})
	if err != nil {
		return failure("reader seed access", err)
	}
	data, readErr := io.ReadAll(object)
	closeErr := object.Close()
	if readErr != nil || closeErr != nil || string(data) != input.Seeds[keys[0]] {
		return errors.New("reader did not retrieve the expected synthetic seed")
	}
	if err = stagingProbes(ctx, root, reader, "reader"); err != nil {
		return err
	}
	writer, err := client(input.Endpoint, input.Users["writer"], transport)
	if err != nil {
		return failure("create writer client", err)
	}
	if err = stagingProbes(ctx, root, writer, "writer"); err != nil {
		return err
	}
	for _, prefix := range []string{"bronze/", "silver/", "gold/"} {
		if err = listLayer(ctx, writer, prefix); err != nil {
			return failure("writer layer listing", err)
		}
		if err = probe(root, prefix, func(p *probeObject) error {
			if err := p.create(ctx, writer); err != nil {
				return failure("writer layer write", err)
			}
			return failureIf("writer layer delete", p.remove(ctx, writer))
		}); err != nil {
			return err
		}
	}
	reset, err := client(input.Endpoint, input.Users["reset"], transport)
	if err != nil {
		return failure("create reset client", err)
	}
	versioning, err := reset.GetBucketVersioning(ctx, bucket)
	if err != nil || versioning.Status != "" {
		return errors.New("reset identity cannot verify an unversioned bucket")
	}
	if err = stagingProbes(ctx, root, reset, "reset"); err != nil {
		return err
	}
	for _, prefix := range []string{"bronze/", "silver/", "gold/"} {
		if err = listLayer(ctx, reset, prefix); err != nil {
			return failure("reset layer listing", err)
		}
		if err = probe(root, prefix, func(p *probeObject) error {
			if err := p.create(ctx, reset); err != nil {
				return failure("reset layer write", err)
			}
			return failureIf("reset layer delete", p.remove(ctx, reset))
		}); err != nil {
			return err
		}
	}
	return nil
}

func failureIf(stage string, err error) error {
	if err != nil {
		return failure(stage, err)
	}
	return nil
}

// Do not print even a coincidental match between a credential and fixed text.
func safeOutput(input request, message string) string {
	values := []string{input.Root.Access, input.Root.Secret}
	for _, user := range input.Users {
		values = append(values, user.Access, user.Secret)
	}
	for _, value := range values {
		if value != "" && strings.Contains(message, value) {
			return ""
		}
	}
	return message
}

func main() {
	if len(os.Args) == 1 {
		fmt.Println("Plan only: create a dedicated demo bucket, scoped users and synthetic seeds. Use --confirm to proceed.")
		return
	}
	if len(os.Args) != 2 || os.Args[1] != "--confirm" {
		fmt.Fprintln(os.Stderr, "Use only --confirm to apply the plan.")
		os.Exit(2)
	}
	var input request
	if err := json.NewDecoder(io.LimitReader(os.Stdin, 1<<20)).Decode(&input); err != nil {
		fmt.Fprintln(os.Stderr, "Invalid private input.")
		os.Exit(1)
	}
	if err := run(input); err != nil {
		message := err.Error() + "\nThe new lab may be partially configured; inspect before retrying.\n"
		fmt.Fprint(os.Stderr, safeOutput(input, message))
		os.Exit(1)
	}
	fmt.Print(safeOutput(input, "Dedicated bucket, scoped identities, synthetic seeds, and access checks are complete.\n"))
}
