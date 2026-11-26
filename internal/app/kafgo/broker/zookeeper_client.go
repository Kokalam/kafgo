package broker

import (
	"errors"
	"log/slog"
	"os"
	"strings"
	"time"

	"github.com/go-zookeeper/zk"
)

type ZooKeeperClient struct {
	conn *zk.Conn
}

func NewZooKeeperClient() ZooKeeperClient {
	return ZooKeeperClient{}
}

func (zc *ZooKeeperClient) Connect() error {
	conn, watch, err := zk.Connect(getHosts(), time.Second*5)
	if err != nil {
		return err
	}
	event := <-watch
	if event.State != zk.StateConnected {
		return errors.New("Failed to connected to Zookeeper")
	}
	zc.conn = conn

	createPath(zc.conn, "/brokers", "")
	createPath(zc.conn, "/topics", "")
	createPath(zc.conn, "/controller", "")

	return nil
}

func (zc *ZooKeeperClient) Close() {
	zc.conn.Close()
}

func (zc *ZooKeeperClient) CreateOrUpdatePersistentNode(path string, data string) error {
	exists, _, err := zc.conn.Exists(path)
	if err != nil {
		return err
	}
	if exists {
		_, err = zc.conn.Set(path, []byte(data), -1)
	} else {
		err = createPath(zc.conn, path, data)
	}
	if err != nil {
		return err
	}
	return nil
}

func (zc *ZooKeeperClient) CreateEphemeralNode(path string, data string) error {
	exists, _, err := zc.conn.Exists(path)
	if err != nil {
		return err
	}
	if exists {
		return nil
	} else {
		_, err = zc.conn.Create(path, []byte(data), 0, zk.WorldACL(zk.FlagEphemeral))
	}
	if err != nil {
		return err
	}
	return nil
}

func (zc *ZooKeeperClient) WatchChildren(path string, callback func([]string)) {
	children, _, watch, err := zc.conn.ChildrenW(path)
	if err != nil {
		slog.Error("Could not watch children at path %s : %s", path, err)
	}
	callback(children)
	event := <-watch
	if event.Type == zk.EventNodeChildrenChanged {
		children, _, err = zc.conn.Children(path)
		if err != nil {
			slog.Error("Could not watch children at path %s : %s", path, err)
		}
		callback(children)
	}
	zc.WatchChildren(path, callback)
}

func (zc *ZooKeeperClient) WatchNode(path string, callback func()) {
	_, _, watch, err := zc.conn.ExistsW(path)
	if err != nil {
		slog.Error("Could not watch node at path %s : %s", path, err)
	}
	callback()
	event := <-watch
	if event.Type == zk.EventNodeDeleted ||
		event.Type == zk.EventNodeDataChanged ||
		event.Type == zk.EventNodeCreated {
		callback()
	}
	zc.WatchNode(path, callback)
}

func (zc *ZooKeeperClient) Process(event zk.Event) {
	switch event.State {
	case zk.StateSyncConnected:
		slog.Info("Connected to ZooKeeper")
	case zk.StateDisconnected:
		slog.Warn("Disconnected from ZooKeeper")
	case zk.StateExpired:
		slog.Warn("ZooKeeper session expired, reconnecting ...")
		zc.Close()
		err := zc.Connect()
		if err != nil {
			slog.Error("Failed to reconnect to ZooKeeper", err.Error(), err)
		}
	}
}

func getHosts() []string {
	hosts, exists := os.LookupEnv("ZOOKEEPER_HOSTS")
	if !exists {
		hosts = "localhost:2181"
	}
	return strings.Split(hosts, ",")
}

func createPath(conn *zk.Conn, path string, data string) error {
	exists, _, err := conn.Exists(path)
	if err != nil {
		return err
	}
	lastSlashIndex := strings.LastIndex(path, "/")
	if lastSlashIndex > 0 {
		parentPath := path[:lastSlashIndex]
		err = createPath(conn, parentPath, "")
		if err != nil {
			return err
		}
	}
	if !exists {
		_, err = conn.Create(path, []byte(data), 0, zk.WorldACL(zk.FlagPersistent))
		if err != nil && err != zk.ErrNodeExists {
			return err
		}
	}
	return nil
}
