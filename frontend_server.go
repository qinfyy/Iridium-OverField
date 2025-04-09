package main

import (
	"embed"
	"io"
	"io/fs"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/gin-gonic/contrib/static"
	"github.com/gin-gonic/gin"
)

var eventStream = make(chan string, 10000)

//go:embed frontend/public
var staticFolder embed.FS

func startServer() {
	r := gin.Default()
	r.GET("/api/start", apiStart)
	r.GET("/api/stop", apiStop)
	r.POST("/api/upload", apiUpload)
	r.GET("/api/stream", stream)
	r.Use(static.Serve("/", EmbedFolder(staticFolder, "frontend/public")))

	defer close(eventStream)
	err := r.Run(":1984")
	if err != nil {
		log.Fatalln("Could not start http server", err)
	}
}

func apiStart(c *gin.Context) {
	go openCapture()
	c.Status(http.StatusOK)
}

func apiStop(c *gin.Context) {
	go closeHandle()
	c.Status(http.StatusOK)
}

func apiUpload(c *gin.Context) {
	file, err := c.FormFile("file")
	if err != nil {
		log.Println("Could not handle upload file", err)
		c.Status(http.StatusBadRequest)
		return
	}
	err = c.SaveUploadedFile(file, os.TempDir()+file.Filename)
	if err != nil {
		log.Println("Could not handle upload file", err)
		c.Status(http.StatusInternalServerError)
		return
	}
	go openPcap(os.TempDir() + file.Filename)
	c.Status(http.StatusOK)
}

func stream(c *gin.Context) {
	c.Header("Content-Type", "text/event-stream")
	c.Header("Cache-Control", "no-cache")
	c.Header("Connection", "keep-alive")
	c.Header("Access-Control-Allow-Origin", "*")

	w := c.Writer
	flusher, ok := w.(http.Flusher)
	if !ok {
		c.AbortWithStatus(http.StatusInternalServerError)
		return
	}

	for {
		select {
		case msg, ok := <-eventStream:
			if !ok {
				// channel closed, exit
				return
			}
			// 格式: "event: packetNotify\ndata: ...\n\n"
			io.WriteString(w, "event: packetNotify\n")
			io.WriteString(w, "data: ")
			io.WriteString(w, msg)
			io.WriteString(w, "\n\n")
			flusher.Flush()

			// 控制最大发送速率，避免卡死前端
			time.Sleep(1 * 10)

		case <-c.Request.Context().Done():
			return
		}
	}
}

func sendStreamMsg(msg string) {
	//go func() {
	//	eventStream <- msg
	//}()

	eventStream <- msg
}

type embedFileSystem struct {
	http.FileSystem
}

func (e embedFileSystem) Exists(prefix string, path string) bool {
	_, err := e.Open(path)
	if err != nil {
		return false
	}
	return true
}

func EmbedFolder(fsEmbed embed.FS, targetPath string) static.ServeFileSystem {
	fsys, err := fs.Sub(fsEmbed, targetPath)
	if err != nil {
		panic(err)
	}
	return embedFileSystem{
		FileSystem: http.FS(fsys),
	}
}
