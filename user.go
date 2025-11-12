package main

import (
	"fmt"
	"io"
	"net"
	"strings"
)

type User struct {
	Name   string
	Addr   string
	C      chan string
	conn   net.Conn
	Server *Server
	Islive chan bool
}

func NewUser(conn net.Conn, server *Server) *User {
	userAddr := conn.RemoteAddr().String()

	user := &User{
		Name:   userAddr,
		Addr:   userAddr,
		C:      make(chan string),
		conn:   conn,
		Server: server,
		Islive: make(chan bool),
	}
	go user.Listenmessage()
	return user
}

func (this *User) Listenmessage() {
	for msg := range this.C {
		this.conn.Write([]byte(msg + "\n"))
	}
	err := this.conn.Close()
	if err != nil {
		return
	}
}

func (this *User) Online() {
	this.Server.maplock.Lock()
	this.Server.Onlinemap[this.Name] = this
	this.Server.maplock.Unlock()
	this.Server.BroadCast(this, "hello")
}

func (this *User) Offline() {
	this.Server.maplock.Lock()
	delete(this.Server.Onlinemap, this.Name)
	this.Server.maplock.Unlock()
	this.Server.BroadCast(this, "Offline")
}

func (this *User) GetOnline() {
	s := "Online:\n"
	this.Server.maplock.Lock()
	for _, nam := range this.Server.Onlinemap {
		s += "[" + nam.Addr + "]" + nam.Name + "\n"
	}
	this.Server.maplock.Unlock()
	this.C <- s
}

func (this *User) Rename(newname string) {

	this.Server.maplock.Lock()
	_, ok := this.Server.Onlinemap[newname]
	this.Server.maplock.Unlock()
	if !ok {

		this.Server.maplock.Lock()
		delete(this.Server.Onlinemap, this.Name)
		this.Server.Onlinemap[newname] = this
		this.Server.maplock.Unlock()
		this.Name = newname
		this.C <- "rename successfully :" + newname
	} else {
		this.C <- "username already exists"
	}

}

func (this *User) GoMessage() {
	buf := make([]byte, 4096)
	for {
		n, err := this.conn.Read(buf)

		if n == 0 {
			this.Offline()
			return
		}
		if err != nil && err != io.EOF {
			fmt.Println("Read err ", err)
			return
		}

		msg := string(buf[:n-2])
		if msg == "-user" {
			this.GetOnline()

		} else if len(msg) > 8 && msg[:8] == "-rename " {
			this.Rename(msg[8:])
		} else if len(msg) > 6 && msg[:6] == "-chat " {
			toname := strings.Split(msg, " ")[1]
			this.Server.maplock.Lock()
			_, ok := this.Server.Onlinemap[toname]

			if ok {
				this.Server.Onlinemap[toname].C <- "[" + this.Addr + "] " + this.Name + " : " + strings.Split(msg, " ")[2]
				this.C <- "successfully"
			} else {
				this.C <- "username inexistence"
			}
			this.Server.maplock.Unlock()
		} else {

			this.Server.BroadCast(this, msg)
		}
		this.Islive <- true

	}
}
