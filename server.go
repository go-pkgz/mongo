package mongo

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/url"
	"regexp"
	"strconv"
	"strings"

	"go.mongodb.org/mongo-driver/bson"
	driver "go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

// Connect to mongo url and return client. Supports expanded url params to pass a set of custom values in the url
func Connect(ctx context.Context, opts *options.ClientOptions, u string, extras ...string) (*driver.Client, map[string]interface{}, error) {
	mongoURL, extMap, err := parseExtMongoURI(u, extras)
	if err != nil {
		return nil, nil, fmt.Errorf("can't parse mongo url: %w", hideURL(err, u))
	}

	res, err := driver.Connect(ctx, opts.ApplyURI(mongoURL))
	if err != nil {
		return nil, nil, fmt.Errorf("can't connect to mongo: %w", hideURL(err, u))
	}

	if err = res.Ping(ctx, nil); err != nil {
		// a canceled context skips the wait for in-use connections after a failed ping
		closeCtx, cancel := context.WithCancel(context.Background())
		cancel()
		_ = res.Disconnect(closeCtx)

		// the server quotes the name it rejects, and with a malformed url a password can be a part of this name
		if strings.Contains(err.Error(), "(InvalidNamespace)") {
			return nil, nil, errors.New("can't ping mongo: invalid database name")
		}
		return nil, nil, fmt.Errorf("can't ping mongo: %w", hideHost(err, u))
	}

	return res, extMap, nil
}

// parseExtMongoURI extracts extra params from extras list and remove them from the url.
// Input example: mongodb://user:password@127.0.0.1:27017/test?ssl=true&ava_db=db1&ava_coll=coll1
func parseExtMongoURI(u string, extras []string) (host string, ex map[string]interface{}, err error) {
	if u == "" {
		return "", nil, errors.New("empty url")
	}
	if len(extras) == 0 {
		return u, nil, nil
	}
	exMap := map[string]interface{}{}

	uu, err := url.Parse(u)
	if err != nil {
		return "", nil, err
	}

	q := uu.Query()
	for _, ex := range extras {
		if val := uu.Query().Get(ex); val != "" {
			exMap[ex] = val
		}
		q.Del(ex)
	}
	uu.RawQuery = q.Encode()
	return uu.String(), exMap, nil
}

// hideURL replaces the errors that quote the url or a part of it, as the password may be in this part
func hideURL(err error, u string) error {
	var fileErr *fs.PathError
	var parseErr *url.Error
	var escapeErr url.EscapeError
	var addrErr *net.AddrError
	var portErr *strconv.NumError
	var dnsErr *net.DNSError
	text := strings.ToLower(err.Error())
	if errors.As(err, &dnsErr) {
		text = strings.ToLower(dnsErr.Error()) // the driver may add a link to its docs
	}
	quoted := strings.Contains(text, "://") || strings.Contains(text, "password=")
	switch {
	case errors.As(err, &fileErr) && (quoted || hasLateAt(u)):
		return fileErr.Err // without the path
	case errors.As(err, &escapeErr):
		return errors.New("invalid url escape")
	case errors.As(err, &addrErr), errors.As(err, &portErr):
		return errors.New("invalid host or port")
	case errors.As(err, &parseErr), quoted:
		return errors.New("invalid url")
	case strings.Contains(text, "saslprepping password"): // names the wrong character
		return errors.New("invalid character in the password")
	case strings.HasPrefix(text, "error parsing uri: unescaped "): // names the sign only
		return err
	default:
		return hideHost(err, u)
	}
}

// hideHost replaces an error that may name the host if a part of the password or the password option
// may be in this host
func hideHost(err error, u string) error {
	if !hasLateAt(u) && !strings.Contains(strings.ToLower(err.Error()), "password=") {
		return err
	}
	for _, ctxErr := range []error{context.DeadlineExceeded, context.Canceled} {
		if errors.Is(err, ctxErr) {
			return fmt.Errorf("connection failed, check the url: %w", ctxErr)
		}
	}
	return errors.New("connection failed, check the url")
}

// hasLateAt checks for an @ in the path or in the options, and for an escaped one after the user info. It is valid
// there, but it can also be the one before the real host, if the password has an unescaped slash, question mark or
// at sign. The driver can take a part of the password for the host then.
func hasLateAt(u string) bool {
	_, rest, _ := strings.Cut(u, "://")
	if i := strings.IndexAny(rest, "/?"); i >= 0 && strings.Contains(rest[i:], "@") {
		return true
	}
	if _, hosts, ok := strings.Cut(rest, "@"); ok {
		rest = hosts
	}
	return reEscapedAt.MatchString(rest)
}

// PrepSort prepares sort params for mongo driver and returns bson.D
// Each field is a separate argument, provided as [+|-]field
// + means ascending, - means descending. Lack of + or - in the beginning of the field name means ascending sort.
func PrepSort(sort ...string) bson.D {
	res := bson.D{}
	for _, s := range sort {
		s = strings.TrimSpace(s)
		if s == "" {
			continue
		}
		switch s[0] {
		case '-':
			res = append(res, bson.E{Key: s[1:], Value: -1})
		case '+':
			res = append(res, bson.E{Key: s[1:], Value: 1})
		default:
			res = append(res, bson.E{Key: s, Value: 1})
		}
	}
	return res
}

// PrepIndex prepares index params for mongo driver and returns IndexModel
func PrepIndex(keys ...string) driver.IndexModel {
	return driver.IndexModel{Keys: PrepSort(keys...)}
}

// Bind request json body from io.Reader to bson record
func Bind(r io.Reader, v interface{}) error {
	body, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	return bson.UnmarshalExtJSON(body, false, v)
}

var reMongoURL = regexp.MustCompile(`mongodb(\+srv)?://([^:]+):([^@]+)@[^/]+/?.*`)

// reEscapedAt finds an escaped @, also if the URL was escaped more than once
var reEscapedAt = regexp.MustCompile(`%(25)*40`)

// SecretsMongoUrls retrieves passwords from mongo urls.
// this is needed to pass mongo password to the logging masking function
func SecretsMongoUrls(urls ...string) (res []string) {
	res = []string{}
	mongoPasswd := func(murl string) (string, bool) {
		if !reMongoURL.MatchString(murl) {
			return "", false
		}
		elems := reMongoURL.FindStringSubmatch(murl)
		if len(elems) < 4 {
			return "", false
		}
		return elems[3], true
	}

	for _, u := range urls {
		if secret, ok := mongoPasswd(u); ok {
			res = append(res, secret)
		}
	}
	return res
}
