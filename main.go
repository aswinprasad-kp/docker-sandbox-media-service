package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"time"

	"shared/pb" // Our shared dictionary

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"google.golang.org/grpc"
)

// server implements our Protobuf contract
type server struct {
	pb.UnimplementedMediaServiceServer
	minioClient *minio.Client
	bucketName  string
}

// UploadFile handles the incoming gRPC stream and pipes it to MinIO
func (s *server) UploadFile(stream pb.MediaService_UploadFileServer) error {
	// 1. Receive the Metadata first
	req, err := stream.Recv()
	if err != nil {
		return err
	}

	metadata := req.GetMetadata()
	if metadata == nil {
		return fmt.Errorf("first message must contain file metadata")
	}
	log.Printf("📥 Incoming Stream: %s (%s)", metadata.FileName, metadata.ContentType)

	// 2. Create the Virtual Pipe
	// pr = Pipe Reader (MinIO sucks from this end)
	// pw = Pipe Writer (We shove gRPC chunks into this end)
	pr, pw := io.Pipe()

	// 3. Start MinIO Upload in the background (Goroutine)
	// We use a channel to signal when MinIO is totally finished
	uploadDone := make(chan error)
	go func() {
		ctx := context.Background()
		_, err := s.minioClient.PutObject(ctx, s.bucketName, metadata.FileName, pr, -1, minio.PutObjectOptions{
			ContentType: metadata.ContentType,
		})
		uploadDone <- err
	}()

	var totalBytes int

	// 4. The Receiving Loop
	for {
		chunkReq, err := stream.Recv()
		if err == io.EOF {
			// API Hub is done streaming! Close our end of the pipe.
			pw.Close()
			break
		}
		if err != nil {
			pw.CloseWithError(err) // Abort the pipe on error
			return err
		}

		chunk := chunkReq.GetChunkData()
		totalBytes += len(chunk)

		// Shove the incoming bytes directly into the pipe
		_, err = pw.Write(chunk)
		if err != nil {
			return err
		}
	}

	// --- Replace the end of UploadFile() with this: ---
	// 5. Wait for the MinIO Goroutine to finish
	err = <-uploadDone
	if err != nil {
		log.Printf("❌ MinIO Upload Failed: %v", err) // 🚨 THE FIX: Print the exact error!
		return fmt.Errorf("minio upload failed: %v", err)
	}

	log.Printf("✅ Saved to MinIO: %s | Total Size: %d bytes", metadata.FileName, totalBytes)

	// 6. Send the real URL back to the API Hub
	fileUrl := fmt.Sprintf("http://localhost:9000/%s/%s", s.bucketName, metadata.FileName)

	return stream.SendAndClose(&pb.FileUploadResponse{
		FileId:  metadata.FileName,
		FileUrl: fileUrl,
		Success: true,
	})
}

func main() {
	// --- 1. MinIO Connection Setup ---
	endpoint := "minio:9000" // Docker internal DNS
	accessKeyID := os.Getenv("MINIO_USER")
	secretAccessKey := os.Getenv("MINIO_PASSWORD")

	minioClient, err := minio.New(endpoint, &minio.Options{
		Creds:  credentials.NewStaticV4(accessKeyID, secretAccessKey, ""),
		Secure: false,
	})
	if err != nil {
		log.Fatalf("Failed to initialize MinIO: %v", err)
	}

	bucketName := "nexus-chat"
	ctx := context.Background()

	// Check if our chat bucket exists, create it if not, and set the public read policy
	for i := 0; i < 10; i++ {
		exists, err := minioClient.BucketExists(ctx, bucketName)
		if err == nil {
			if !exists {
				err = minioClient.MakeBucket(ctx, bucketName, minio.MakeBucketOptions{})
				if err != nil {
					log.Fatalf("Error creating bucket: %v", err)
				}
				log.Printf("🪣 Created fresh MinIO bucket: %s", bucketName)
			} else {
				log.Printf("✅ MinIO bucket '%s' already exists", bucketName)
			}

			// Apply the public read policy unconditionally
			policy := fmt.Sprintf(`{"Version": "2012-10-17","Statement": [{"Action": ["s3:GetObject"],"Effect": "Allow","Principal": "*","Resource": ["arn:aws:s3:::%s/*"]}]}`, bucketName)
			err = minioClient.SetBucketPolicy(ctx, bucketName, policy)
			if err != nil {
				log.Printf("⚠️ Warning: Failed to set bucket policy: %v", err)
			} else {
				log.Printf("🔓 Enforced Public Read policy on bucket: %s", bucketName)
			}
			break // Success! Break out of the loop.
		}
		log.Printf("⏳ Waiting for MinIO to boot... (Retrying in 2s)")
		time.Sleep(2 * time.Second)
	}

	// --- 2. Start the gRPC Server ---
	port := ":50051"
	lis, err := net.Listen("tcp", port)
	if err != nil {
		log.Fatalf("failed to listen: %v", err)
	}

	s := grpc.NewServer()
	pb.RegisterMediaServiceServer(s, &server{
		minioClient: minioClient,
		bucketName:  bucketName,
	})

	log.Printf("🚀 Media Engine online. Listening on %s", port)
	if err := s.Serve(lis); err != nil {
		log.Fatalf("failed to serve: %v", err)
	}
}
