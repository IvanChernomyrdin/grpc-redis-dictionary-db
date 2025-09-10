package main

import (
	"context"
	"log"
	"os"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "gRPC_go_Redis/proto/proto"
)

const serverAddr = "localhost:50051"

func main() {
	table := strings.ToLower(os.Args[1])

	conn, err := grpc.NewClient(serverAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("Не удалось подключиться к серверу: %v", err)
	}
	defer conn.Close()

	client := pb.NewDictionaryServiceClient(conn)

	switch table {
	case "authorities":
		login := os.Args[2]
		client.GetAuthorities(context.Background(), &pb.GetAuthority{
			Login: login,
		})
	case "authoritiesall":
		client.GetAuthoritiesAll(context.Background(), &pb.Empty{})
	case "districts":
		client.GetDistricts(context.Background(), &pb.Empty{})
	case "portsall":
		client.GetPortsAll(context.Background(), &pb.Empty{})
	case "ports":
		login := os.Args[2]
		client.GetPorts(context.Background(), &pb.GetPort{
			Login: login,
		})
	case "flags":
		client.GetFlags(context.Background(), &pb.Empty{})
	case "inspectors":
		login := os.Args[2]
		client.GetInspectors(context.Background(), &pb.GetInspector{
			Login: login,
		})
	case "types":
		client.GetTypes(context.Background(), &pb.Empty{})
	case "areas":
		client.GetAreas(context.Background(), &pb.Empty{})
	case "classes":
		client.GetClasses(context.Background(), &pb.Empty{})
	case "certificatecodes":
		client.GetCertificateCodes(context.Background(), &pb.Empty{})
	case "conventions":
		client.GetConventions(context.Background(), &pb.Empty{})
	case "references":
		client.GetReferences(context.Background(), &pb.Empty{})
	case "deficiencygroups":
		client.GetDeficiencyGroups(context.Background(), &pb.Empty{})
	case "deficiencycode":
		client.GetDeficiencyCodes(context.Background(), &pb.Empty{})
	case "deficiencyaction":
		client.GetDeficiencyActions(context.Background(), &pb.Empty{})
	case "cic":
		client.GetCic(context.Background(), &pb.Empty{})
	case "userports":
		login := os.Args[2]
		client.GetUserPorts(context.Background(), &pb.UserPortsName{
			Login: login,
		})
	default:
		log.Fatalf("Неизвестный справочник: %s", table)
	}
}
