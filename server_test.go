package mongo

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	driver "go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

func TestServer_NewServerGood(t *testing.T) {
	mongoURL := os.Getenv("MONGO_TEST") + "/test"
	m, ext, err := Connect(context.Background(), options.Client(), mongoURL)
	defer m.Disconnect(context.Background())
	require.NoError(t, err)
	assert.Equal(t, 0, len(ext), "no extras")
	assert.NotNil(t, m)
}

func TestServer_NewServerBad(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond*100)
	defer cancel()

	_, _, err := Connect(ctx, options.Client(), "mongodb://127.0.0.1:27019/test")
	assert.NotNil(t, err)
	t.Log(err)

	_, _, err = Connect(ctx, options.Client(), "mongodb://127.0.0.1:27019/test?blah=xxx")
	assert.NotNil(t, err)
	t.Log(err)
}

func TestServer_ErrorHidesPassword(t *testing.T) {
	const parse, connect = "can't parse mongo url: ", "can't connect to mongo: "
	tests := []struct {
		name, url, err string
		extras         []string
	}{
		{"wrong port with extra params", "mongodb://user:secret@127.0.0.1:27o17/test?foo=bar", parse + "invalid url", []string{"foo"}},
		{"wrong port", "mongodb://user:secret@127.0.0.1:27o17/test", connect + "invalid host or port", nil},
		{"wrong escape", "mongodb://user:100%secret@127.0.0.1:27017/test", connect + "invalid url escape", nil},
		{"wrong escape with extra params", "mongodb://user:100%secret@127.0.0.1:27017/test?foo=bar",
			parse + "invalid url escape", []string{"foo"}},
		{"slash in the password", "mongodb://user:sec/ret@127.0.0.1:27017/test",
			connect + "error parsing uri: unescaped slash in password", nil},
		{"at sign and slash in the password", "mongodb://user:a@secret/100%secret@127.0.0.1:27017/test", connect + "invalid url escape", nil},
		{"at sign and colon in the password", "mongodb://user:a@b:secret/c@127.0.0.1:27017/test", connect + "invalid host or port", nil},
		{"escaped at sign before the host", "mongodb://user:secret%40127.0.0.1:27017/test", connect + "invalid host or port", nil},
		{"no at sign before the host", "mongodb://user:secret127.0.0.1:27017/test", connect + "invalid host or port", nil},
		{"password of the key", "mongodb://127.0.0.1:27017/test?tlsCertificateKeyFilePassword=100%secret", connect + "invalid url escape", nil},
		{"password of the key in another option", "mongodb://127.0.0.1:27017/test?tls=true?tlsCertificateKeyFilePassword=secret",
			connect + "invalid url", nil},
		{"two urls", "mongodb://user:secret1@127.0.0.1:27017/test?tls=true,mongodb://user:secret2@127.0.0.1:27018/test",
			connect + "invalid url", nil},
		{"two urls with a service name", "mongodb+srv://user:secret1@a.example.com/test?srvServiceName=mongodb," +
			"mongodb+srv://user:secret2@b.example.com/test", connect + "invalid url", nil},
		{"wrong option", "mongodb://user:secret@127.0.0.1:27017/test?maxPoolSize=ten",
			connect + `error parsing uri: invalid value for "maxPoolSize": "ten"`, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, _, err := Connect(context.Background(), options.Client(), tt.url, tt.extras...)
			assert.EqualError(t, err, tt.err)
		})
	}
}

func TestServer_PingErrorHidesPassword(t *testing.T) {
	mongoURL := strings.Replace(getMongoURL(t), "mongodb://", "mongodb://user:secret1@", 1)
	for _, path := range []string{
		"/test,mongodb://user:secret2@127.0.0.1:27018/test",
		"/test,mongodb+srv://user:secret2@example.com/test",
		"//user:secret2@127.0.0.1:27018/test",
		"/test&tlsCertificateKeyFile=/key.pem&tlsCertificateKeyFilePassword=secret2",
	} {
		_, _, err := Connect(context.Background(), options.Client(), mongoURL+path)
		assert.EqualError(t, err, "can't ping mongo: invalid database name", path)
	}

	_, _, err := Connect(context.Background(), options.Client(), mongoURL+"/test")
	assert.ErrorContains(t, err, "Authentication failed")
}

func TestServer_hideURLKeepsDNSError(t *testing.T) {
	err := fmt.Errorf("see https://pkg.go.dev/go.mongodb.org/mongo-driver/mongo#hdr-Potential_DNS_Issues: %w",
		&net.DNSError{Err: "cannot unmarshal DNS message", Name: "_mongodb._tcp.example.com"})
	assert.Equal(t, err, hideURL(err))
}

func TestServer_parse(t *testing.T) {
	tbl := []struct {
		mongoURL string
		ext      []string
		cleanURL string
		extMap   map[string]interface{}
		isErr    bool
	}{
		{
			"mongodb://127.0.0.3:27017/test", nil,
			"mongodb://127.0.0.3:27017/test", nil, false,
		},
		{
			"mongodb://127.0.0.3:27017/test?blah=foo&blah2=foo2", []string{"blah", "blah2"},
			"mongodb://127.0.0.3:27017/test", map[string]interface{}{"blah": "foo", "blah2": "foo2"}, false,
		},
		{
			"mongodb://127.0.0.3:27017/test?ssl=true&blah=foo&blah2=foo2", []string{"blah", "blah2"},
			"mongodb://127.0.0.3:27017/test?ssl=true", map[string]interface{}{"blah": "foo", "blah2": "foo2"}, false,
		},
		{
			"mongodb://127.0.0.3:27017/test?blah=foo&blah2=foo2&ssl=true", []string{"blah", "blah2"},
			"mongodb://127.0.0.3:27017/test?ssl=true", map[string]interface{}{"blah": "foo", "blah2": "foo2"}, false,
		},
		{
			"", nil,
			"", nil, true,
		},
	}

	for i, tt := range tbl {
		t.Run(strconv.Itoa(i), func(t *testing.T) {
			cleanURL, extMap, err := parseExtMongoURI(tt.mongoURL, tt.ext)
			if tt.isErr {
				assert.NotNil(t, err, "expect error #%d", i)
				return
			}
			require.NoError(t, err)
			assert.EqualValues(t, tt.cleanURL, cleanURL)
			assert.EqualValues(t, tt.extMap, extMap)
		})
	}
}

func TestGetMongoURLTesting(t *testing.T) {
	keepURL := os.Getenv("MONGO_TEST")
	defer os.Setenv("MONGO_TEST", keepURL)

	err := os.Setenv("MONGO_TEST", "mongodb://127.0.0.1:27017/test?debug=true")
	require.NoError(t, err)
	url := getMongoURL(t)
	assert.Equal(t, os.Getenv("MONGO_TEST"), url)

	err = os.Setenv("MONGO_TEST", "")
	require.NoError(t, err)
	url = getMongoURL(t)
	assert.Equal(t, "mongodb://mongo:27017", url)
}

func TestGetMongoURLTestingSkip(t *testing.T) {
	keepURL := os.Getenv("MONGO_TEST")
	defer func() {
		require.NoError(t, os.Setenv("MONGO_TEST", keepURL))
	}()

	err := os.Setenv("MONGO_TEST", "skip")
	require.NoError(t, err)
	_ = getMongoURL(t)
	assert.Fail(t, "should skip")
}

func TestPrepSort(t *testing.T) {

	tbl := []struct {
		inp []string
		out bson.D
	}{
		{nil, bson.D{}},
		{[]string{"f1", " f2", "-f3 ", "+f4"}, bson.D{{"f1", 1}, {"f2", 1}, {"f3", -1}, {"f4", 1}}},
		{[]string{"+f1", " -f2", "-f3", " f4 "}, bson.D{{"f1", 1}, {"f2", -1}, {"f3", -1}, {"f4", 1}}},
		{[]string{"", "f1", " "}, bson.D{{"f1", 1}}},
	}

	for i, tt := range tbl {
		t.Run(strconv.Itoa(i), func(t *testing.T) {
			out := PrepSort(tt.inp...)
			assert.EqualValues(t, tt.out, out)
		})
	}
}

func TestPrepIndex(t *testing.T) {
	tbl := []struct {
		inp []string
		out driver.IndexModel
	}{
		{nil, driver.IndexModel{Keys: bson.D{}}},
		{[]string{"f1", " f2", "-f3 ", "+f4"}, driver.IndexModel{Keys: bson.D{{"f1", 1}, {"f2", 1}, {"f3", -1}, {"f4", 1}}}},
		{[]string{"+f1", " -f2", "-f3", " f4 "}, driver.IndexModel{Keys: bson.D{{"f1", 1}, {"f2", -1}, {"f3", -1}, {"f4", 1}}}},
	}

	for i, tt := range tbl {
		t.Run(strconv.Itoa(i), func(t *testing.T) {
			out := PrepIndex(tt.inp...)
			assert.EqualValues(t, tt.out, out)
		})
	}
}

func TestBind(t *testing.T) {
	type request struct {
		Fields     []string `json:"fields" bson:"fields"`
		Filter     bson.M   `json:"filter" bson:"filter"`
		Psrc       string   `json:"psrc" bson:"psrc"`
		SubTotals  bool     `json:"subtotals" bson:"subtotals"`
		StatFilter bson.M   `json:"stat_filter" bson:"stat_filter"`
		Sort       bson.D   `json:"sort" bson:"sort"`
		Dry        bool     `json:"dry" bson:"dry"`
		Encrypted  bool     `json:"-" bson:"-"`
	}
	body := bytes.NewBufferString(`{"fields":["cusip","acc"], "filter":{"trade_dt":{"$gte":{"$date":"2020-08-17T00:00:00-04:00"}, "$lt":{"$date":"2020-08-21T23:59:59-04:00"}}}, "psrc":"DEMO", "sort":{"day":1, "trade_id":1}, "stat_filter":{}, "subtotals":false}`)

	res := request{}
	err := Bind(body, &res)
	require.NoError(t, err)
	t.Logf("%+v", res)

	assert.Equal(t, []string{"cusip", "acc"}, res.Fields) // nolint
	assert.Equal(t, bson.M{"trade_dt": bson.M{"$gte": primitive.DateTime(1597636800000), "$lt": primitive.DateTime(1598068799000)}}, res.Filter)
	assert.Equal(t, bson.D{{"day", int32(1)}, {"trade_id", int32(1)}}, res.Sort)

	assert.Equal(t, "DEMO", res.Psrc)

	body = bytes.NewBufferString(`{"fields":["cusip","acc"], "filter":{"trade_dt":{"$gte":{"$date":"2020-08-17T00:00:00-04:00"}, "$lt":{"$date":"2020-08-21T23:59:59-04:00"}}}, "page":{"num":0, "size":50}, "psrc":"DEMO", "sort":{"trade_id":1, "day":1}, "stat_filter":{}, "subtotals":false}`)

	res = request{}
	err = Bind(body, &res)
	require.NoError(t, err)
	t.Logf("%+v", res)

	assert.Equal(t, []string{"cusip", "acc"}, res.Fields)
	assert.Equal(t, bson.M{"trade_dt": bson.M{"$gte": primitive.DateTime(1597636800000), "$lt": primitive.DateTime(1598068799000)}}, res.Filter)
	assert.Equal(t, bson.D{{"trade_id", int32(1)}, {"day", int32(1)}}, res.Sort)

	assert.Equal(t, "DEMO", res.Psrc)

	body = bytes.NewBufferString(`{"fields":["cusip","acc"], "filter":{"trade_dt":{"$gte":{"$date":"2020-08-17T04:00:00Z"}, "$lt":{"$date":"2020-08-21T23:59:59-04:00"}}}, "page":{"num":0, "size":50}, "psrc":"DEMO", "sort":{"trade_id":1, "day":1}, "stat_filter":{}, "subtotals":false}`)

	res = request{}
	err = Bind(body, &res)
	require.NoError(t, err)
	t.Logf("%+v", res)
	assert.Equal(t, bson.M{"trade_dt": bson.M{"$gte": primitive.DateTime(1597636800000), "$lt": primitive.DateTime(1598068799000)}}, res.Filter)
}

func TestSecretsMongoUrls(t *testing.T) {
	tests := []struct {
		name string
		urls []string
		want []string
	}{
		{
			name: "Standard MongoDB URL",
			urls: []string{"mongodb://user:password@localhost:27017/database"},
			want: []string{"password"},
		},
		{
			name: "MongoDB+SRV URL",
			urls: []string{"mongodb+srv://user:password@localhost/database"},
			want: []string{"password"},
		},
		{
			name: "Mixed URLs",
			urls: []string{"mongodb://user:password@localhost:27017/database", "mongodb+srv://user:secret@localhost/database"},
			want: []string{"password", "secret"},
		},
		{
			name: "Invalid URLs",
			urls: []string{"mongodb://user@localhost:27017/database", "http://localhost"},
			want: []string{},
		},
		{
			name: "Empty URLs",
			urls: []string{},
			want: []string{},
		},
		{
			name: "Empty String",
			urls: []string{""},
			want: []string{},
		},
		{
			name: "Non-Matching String",
			urls: []string{"blah"},
			want: []string{},
		},
		{
			name: "URL Without Credentials",
			urls: []string{"mongodb://mongo:27017/test?db=test&collection=DEMO"},
			want: []string{},
		},
		{
			name: "URL Without Database",
			urls: []string{"mongodb://db.example.com:27017?db=mydb&collection=mycoll"},
			want: []string{},
		},
		{
			name: "URL With Credentials",
			urls: []string{
				"mongodb://root:abcdefg@mongo:27017/admin?db=mydb&collection=mycoll",
				"mongodb://root:xyz@mongo:27017/admin?db=mydb&collection=mycoll",
			},
			want: []string{"abcdefg", "xyz"},
		},
		{
			name: "URL Without Password",
			urls: []string{"mongodb://root@mongo:27017/admin?db=mydb&collection=mycoll"},
			want: []string{},
		},
		{
			name: "URL With Missing Password",
			urls: []string{"mongodb://user:@localhost:27017/database"},
			want: []string{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := SecretsMongoUrls(tt.urls...)
			assert.Equal(t, tt.want, got)
		})
	}
}
