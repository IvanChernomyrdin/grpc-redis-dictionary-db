package main

import (
	"context"
	"log"
	"os"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "gRPC_go_Redis/proto"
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
	case "inspectiontypes":
		client.GetInspectionType(context.Background(), &pb.Empty{})
	case "inspectiondetention":
		client.GetInspectionDetention(context.Background(), &pb.Empty{})
	case "inspectionresults":
		client.GetInspectionResults(context.Background(), &pb.Empty{})
	case "mmsitoflags":
		client.GetMMSIToFlags(context.Background(), &pb.Empty{})
	case "callsigntoflags":
		client.GetCallSignToFlags(context.Background(), &pb.Empty{})
	case "authorities":
		login := os.Args[2]
		client.GetAuthorities(context.Background(), &pb.GetAuthority{
			Login: login,
		})
	case "authoritiesall":
		client.GetAuthoritiesAll(context.Background(), &pb.Empty{})
	case "inspectors":
		login := os.Args[2]
		client.GetInspectors(context.Background(), &pb.GetInspector{
			Login: login,
		})
	case "districts":
		client.GetDistricts(context.Background(), &pb.Empty{})
	case "portsforuser":
		client.GetPortsForUser(context.Background(), &pb.Empty{})
	case "ports":
		login := os.Args[2]
		client.GetPorts(context.Background(), &pb.GetPort{
			Login: login,
		})
	case "flags":
		client.GetFlags(context.Background(), &pb.Empty{})
	case "types":
		client.GetTypes(context.Background(), &pb.Empty{})
	case "classes":
		client.GetClasses(context.Background(), &pb.Empty{})
	case "certificatecodes":
		client.GetCertificateCodes(context.Background(), &pb.Empty{})
	case "conventions":
		client.GetConventions(context.Background(), &pb.Empty{})
	case "references":
		client.GetReferences(context.Background(), &pb.Empty{})
	case "deficiencygroups":
		login := os.Args[2]
		client.GetDeficiencyGroups(context.Background(), &pb.GetDeficiencyGroup{
			Login: login,
		})
	case "deficiencycode":
		login := os.Args[2]
		client.GetDeficiencyCodes(context.Background(), &pb.GetDeficiencyCode{
			Login: login,
		})
	case "deficiencyaction":
		login := os.Args[2]
		client.GetDeficiencyActions(context.Background(), &pb.GetDeficiencyAction{
			Login: login,
		})
	case "districtsuser":
		login := os.Args[2]
		client.GetDistrictsUser(context.Background(), &pb.GetDistrictUser{
			Login: login,
		})
	case "annex2items":
		client.GetAnnex2Items(context.Background(), &pb.Empty{})
	case "cic":
		client.GetCic(context.Background(), &pb.Empty{})
	case "fic":
		client.GetFic(context.Background(), &pb.Empty{})
	case "ecertificatestatus":
		client.GetECertificateStatuses(context.Background(), &pb.Empty{})
	default:
		log.Fatalf("Неизвестный справочник: %s", table)
	}
}
