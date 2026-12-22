// Package sidkafka provides a single-file zero-dependency Go wrapper for SidKafka (:9092).
package sidkafka

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"strings"
	"sync"
	"time"
)

const (
	msgProduce      byte = 0x01
	msgFetch        byte = 0x02
	msgMetadata     byte = 0x03
	msgCreateTopic  byte = 0x04
	msgProduceBatch byte = 0x07
	msgJoinGroup    byte = 0x08
	msgLeaveGroup   byte = 0x09
	msgCommitOffset byte = 0x0a
	msgFetchOffset  byte = 0x0b
	msgApiVersions  byte = 0x0c
	msgAuth         byte = 0x0d
	msgErrorResp    byte = 0x7f
)

type Message struct {
	Topic     string
	Partition int32
	Offset    int64
	Value     []byte
}

type Client struct {
	mu        sync.Mutex
	conn      net.Conn
	namespace string
}

func Connect(rawURI string) (*Client, error) {
	if !strings.Contains(rawURI, "://") {
		rawURI = "sidkafka://" + rawURI
	}
	u, err := url.Parse(rawURI)
	if err != nil {
		return nil, err
	}
	host := u.Hostname()
	if host == "" {
		host = "127.0.0.1"
	}
	port := u.Port()
	if port == "" {
		port = "9092"
	}
	token := ""
	if u.User != nil {
		if pw, ok := u.User.Password(); ok {
			token = pw
		} else {
			token = u.User.Username()
		}
	}
	ns := strings.Trim(u.Path, "/")

	conn, err := net.DialTimeout("tcp", net.JoinHostPort(host, port), 5*time.Second)
	if err != nil {
		return nil, err
	}
	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	c := &Client{conn: conn, namespace: ns}
	if token != "" {
		var buf bytes.Buffer
		buf.WriteByte(msgAuth)
		writeStr(&buf, token)
		resp, err := c.rpc(buf.Bytes())
		if err != nil {
			_ = c.Close()
			return nil, err
		}
		if len(resp) < 5 {
			_ = c.Close()
			return nil, errors.New("sidkafka: malformed auth response")
		}
		errCode := int32(binary.BigEndian.Uint32(resp[1:5]))
		if errCode != 0 {
			_ = c.Close()
			return nil, errors.New("sidkafka: authentication failed")
		}
	}
	return c, nil
}

func (c *Client) fullTopic(topic string) string {
	if c.namespace != "" && !strings.HasPrefix(topic, c.namespace+".") {
		return c.namespace + "." + topic
	}
	return topic
}

func (c *Client) CreateTopic(topic string, partitions int32, rf int16) error {
	var buf bytes.Buffer
	buf.WriteByte(msgCreateTopic)
	writeStr(&buf, c.fullTopic(topic))
	_ = binary.Write(&buf, binary.BigEndian, partitions)
	_ = binary.Write(&buf, binary.BigEndian, rf)
	resp, err := c.rpc(buf.Bytes())
	if err != nil {
		return err
	}
	if len(resp) < 5 {
		return errors.New("sidkafka: malformed create_topic response")
	}
	errCode := int32(binary.BigEndian.Uint32(resp[1:5]))
	if errCode != 0 {
		msg, _ := readStr(bytes.NewReader(resp[5:]))
		return fmt.Errorf("sidkafka: create_topic failed: %s", msg)
	}
	return nil
}

func (c *Client) Produce(topic string, partition int32, value []byte) (int64, error) {
	var buf bytes.Buffer
	buf.WriteByte(msgProduce)
	writeStr(&buf, c.fullTopic(topic))
	_ = binary.Write(&buf, binary.BigEndian, partition)
	_ = binary.Write(&buf, binary.BigEndian, uint32(len(value)))
	buf.Write(value)
	resp, err := c.rpc(buf.Bytes())
	if err != nil {
		return -1, err
	}
	if len(resp) < 13 {
		return -1, errors.New("sidkafka: malformed produce response")
	}
	off := int64(binary.BigEndian.Uint64(resp[1:9]))
	errCode := int32(binary.BigEndian.Uint32(resp[9:13]))
	if errCode != 0 {
		msg, _ := readStr(bytes.NewReader(resp[13:]))
		return -1, fmt.Errorf("sidkafka: produce failed: %s", msg)
	}
	return off, nil
}

func (c *Client) Fetch(topic string, partition int32, offset int64, maxBytes int32) ([]Message, error) {
	t := c.fullTopic(topic)
	var buf bytes.Buffer
	buf.WriteByte(msgFetch)
	writeStr(&buf, t)
	_ = binary.Write(&buf, binary.BigEndian, partition)
	_ = binary.Write(&buf, binary.BigEndian, offset)
	_ = binary.Write(&buf, binary.BigEndian, maxBytes)
	resp, err := c.rpc(buf.Bytes())
	if err != nil {
		return nil, err
	}
	r := bytes.NewReader(resp)
	_, _ = r.ReadByte()
	var errCode int32
	_ = binary.Read(r, binary.BigEndian, &errCode)
	errMsg, _ := readStr(r)
	if errCode != 0 {
		return nil, fmt.Errorf("sidkafka: fetch failed: %s", errMsg)
	}
	var count uint32
	if err := binary.Read(r, binary.BigEndian, &count); err != nil {
		return nil, err
	}
	msgs := make([]Message, 0, count)
	for i := uint32(0); i < count; i++ {
		var moff int64
		var mlen uint32
		if err := binary.Read(r, binary.BigEndian, &moff); err != nil {
			return nil, err
		}
		if err := binary.Read(r, binary.BigEndian, &mlen); err != nil {
			return nil, err
		}
		val := make([]byte, mlen)
		if _, err := io.ReadFull(r, val); err != nil {
			return nil, err
		}
		msgs = append(msgs, Message{Topic: t, Partition: partition, Offset: moff, Value: val})
	}
	return msgs, nil
}

func (c *Client) ApiVersions() (uint16, uint16, bool, error) {
	resp, err := c.rpc([]byte{msgApiVersions})
	if err != nil {
		return 0, 0, false, err
	}
	if len(resp) < 6 {
		return 0, 0, false, errors.New("sidkafka: malformed api_versions response")
	}
	return binary.BigEndian.Uint16(resp[1:3]), binary.BigEndian.Uint16(resp[3:5]), resp[5] != 0, nil
}

func (c *Client) ProduceBatch(topic string, partition int32, values [][]byte) (int64, error) {
	if len(values) == 0 {
		return -1, errors.New("sidkafka: values must not be empty")
	}
	var buf bytes.Buffer
	buf.WriteByte(msgProduceBatch)
	writeStr(&buf, c.fullTopic(topic))
	_ = binary.Write(&buf, binary.BigEndian, partition)
	_ = binary.Write(&buf, binary.BigEndian, uint32(len(values)))
	for _, v := range values {
		_ = binary.Write(&buf, binary.BigEndian, uint32(len(v)))
		buf.Write(v)
	}
	resp, err := c.rpc(buf.Bytes())
	if err != nil {
		return -1, err
	}
	if len(resp) < 13 {
		return -1, errors.New("sidkafka: malformed produce_batch response")
	}
	off := int64(binary.BigEndian.Uint64(resp[1:9]))
	errCode := int32(binary.BigEndian.Uint32(resp[9:13]))
	if errCode != 0 {
		msg, _ := readStr(bytes.NewReader(resp[13:]))
		return -1, fmt.Errorf("sidkafka: produce_batch failed: %s", msg)
	}
	return off, nil
}

func (c *Client) JoinGroup(group, memberID, topic string) ([]int32, error) {
	var buf bytes.Buffer
	buf.WriteByte(msgJoinGroup)
	writeStr(&buf, group)
	writeStr(&buf, memberID)
	writeStr(&buf, c.fullTopic(topic))
	resp, err := c.rpc(buf.Bytes())
	if err != nil {
		return nil, err
	}
	r := bytes.NewReader(resp)
	_, _ = r.ReadByte()
	var errCode int32
	_ = binary.Read(r, binary.BigEndian, &errCode)
	msg, _ := readStr(r)
	if errCode != 0 {
		return nil, fmt.Errorf("sidkafka: join_group failed: %s", msg)
	}
	var cnt uint32
	if err := binary.Read(r, binary.BigEndian, &cnt); err != nil {
		return nil, err
	}
	parts := make([]int32, cnt)
	for i := uint32(0); i < cnt; i++ {
		_ = binary.Read(r, binary.BigEndian, &parts[i])
	}
	return parts, nil
}

func (c *Client) LeaveGroup(group, memberID string) error {
	var buf bytes.Buffer
	buf.WriteByte(msgLeaveGroup)
	writeStr(&buf, group)
	writeStr(&buf, memberID)
	resp, err := c.rpc(buf.Bytes())
	if err != nil {
		return err
	}
	if len(resp) < 5 {
		return errors.New("sidkafka: malformed leave_group response")
	}
	if int32(binary.BigEndian.Uint32(resp[1:5])) != 0 {
		msg, _ := readStr(bytes.NewReader(resp[5:]))
		return fmt.Errorf("sidkafka: leave_group failed: %s", msg)
	}
	return nil
}

func (c *Client) CommitOffset(group, topic string, partition int32, offset int64) error {
	var buf bytes.Buffer
	buf.WriteByte(msgCommitOffset)
	writeStr(&buf, group)
	writeStr(&buf, c.fullTopic(topic))
	_ = binary.Write(&buf, binary.BigEndian, partition)
	_ = binary.Write(&buf, binary.BigEndian, offset)
	resp, err := c.rpc(buf.Bytes())
	if err != nil {
		return err
	}
	if len(resp) < 5 || int32(binary.BigEndian.Uint32(resp[1:5])) != 0 {
		return errors.New("sidkafka: commit_offset failed")
	}
	return nil
}

func (c *Client) FetchOffset(group, topic string, partition int32) (int64, error) {
	var buf bytes.Buffer
	buf.WriteByte(msgFetchOffset)
	writeStr(&buf, group)
	writeStr(&buf, c.fullTopic(topic))
	_ = binary.Write(&buf, binary.BigEndian, partition)
	resp, err := c.rpc(buf.Bytes())
	if err != nil {
		return 0, err
	}
	if len(resp) < 13 {
		return 0, errors.New("sidkafka: malformed fetch_offset response")
	}
	off := int64(binary.BigEndian.Uint64(resp[1:9]))
	errCode := int32(binary.BigEndian.Uint32(resp[9:13]))
	if errCode != 0 || off < 0 {
		return 0, nil
	}
	return off, nil
}

func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.conn != nil {
		err := c.conn.Close()
		c.conn = nil
		return err
	}
	return nil
}

func (c *Client) rpc(payload []byte) ([]byte, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.conn == nil {
		return nil, errors.New("sidkafka: connection closed")
	}
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(len(payload)))
	if _, err := c.conn.Write(hdr[:]); err != nil {
		return nil, err
	}
	if _, err := c.conn.Write(payload); err != nil {
		return nil, err
	}
	if _, err := io.ReadFull(c.conn, hdr[:]); err != nil {
		return nil, err
	}
	rlen := binary.BigEndian.Uint32(hdr[:])
	rbuf := make([]byte, rlen)
	if _, err := io.ReadFull(c.conn, rbuf); err != nil {
		return nil, err
	}
	if len(rbuf) > 0 && rbuf[0] == msgErrorResp && len(rbuf) >= 7 {
		msg, _ := readStr(bytes.NewReader(rbuf[5:]))
		return nil, fmt.Errorf("sidkafka broker error: %s", msg)
	}
	return rbuf, nil
}

func writeStr(w *bytes.Buffer, s string) {
	b := []byte(s)
	_ = binary.Write(w, binary.BigEndian, uint16(len(b)))
	w.Write(b)
}

func readStr(r *bytes.Reader) (string, error) {
	var n uint16
	if err := binary.Read(r, binary.BigEndian, &n); err != nil {
		return "", err
	}
	b := make([]byte, n)
	if _, err := io.ReadFull(r, b); err != nil {
		return "", err
	}
	return string(b), nil
}
