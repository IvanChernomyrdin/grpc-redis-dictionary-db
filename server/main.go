package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"net/http"
	"time"

	_ "github.com/denisenkom/go-mssqldb"
	"github.com/go-redis/redis/v8"
	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"github.com/rs/cors"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"

	pb "gRPC_go_Redis/proto/proto"
)

const (
	port       = ":50051"
	httpPort   = ":9000"
	sqlConnStr = "sqlserver://sa:ulpV@lqzdp@192.168.202.108:1433?database=NEW_ISGS_Ex"
	redisAddr  = "localhost:6379"
)

var ctx = context.Background()

type server struct {
	pb.UnimplementedDictionaryServiceServer
	db    *sql.DB
	redis *redis.Client
}

func (s *server) GetAuthorities(ctx context.Context, AuthUserName *pb.GetAuthority) (*pb.AuthoritiesListResponse, error) {
	// Проверяем, есть ли данные в кэше Redis
	val, err := s.redis.Get(ctx, "Authorities").Result()
	if err == redis.Nil {
		// Данные не найдены в кэше, запрашиваем из базы данных
		query := `
			SELECT 
				[t1].[ID],
				[t1].[Code],
				[t1].[Name],
				[t3].[Code],
				CASE [t4].[Inherit] WHEN 1 THEN 1 ELSE 0 END
      		FROM [dbo].[Countries] [t1]
			INNER JOIN [dbo].[CountriesMOUs] 		[t2] ON [t1].[ID] = [t2].[Country]
			INNER JOIN [dbo].[MOUs] 				[t3] ON [t2].[MOU] = [t3].[ID]
			INNER JOIN [dbo].[AccessToAuthorities] 	[t4] ON [t4].[Login] = @Login 
																AND [t1].[ID] = [t4].[Authority]
		`

		rows, err := s.db.QueryContext(ctx, query,
			sql.Named("Login", AuthUserName.Login),
		)
		if err != nil {
			return nil, err
		}
		defer rows.Close()

		var authorities []*pb.Authorities
		for rows.Next() {
			var p pb.Authorities
			if err := rows.Scan(&p.ID, &p.Code, &p.Name, &p.MOU, &p.Inherit); err != nil {
				return nil, err
			}
			authorities = append(authorities, &p)
		}

		if err := rows.Err(); err != nil {
			return nil, err
		}

		// Сериализуем данные в JSON перед сохранением в Redis
		authoritiesJSON, err := json.Marshal(authorities)
		if err != nil {
			log.Printf("Ошибка при сериализации данных: %v", err)
			return nil, err
		}

		// Сохраняем данные в Redis на 10 минут
		err = s.redis.Set(ctx, "Authorities", authoritiesJSON, 10*time.Minute).Err()
		if err != nil {
			log.Printf("Ошибка при сохранении данных в Redis: %v", err)
		}

		return &pb.AuthoritiesListResponse{Items: authorities}, nil
	} else if err != nil {
		return nil, err
	}

	// Данные найдены в кэше, десериализуем их
	var authorities []*pb.Authorities
	err = json.Unmarshal([]byte(val), &authorities)
	if err != nil {
		log.Printf("Ошибка при десериализации данных из Redis: %v", err)
		return nil, err
	}

	// Возвращаем данные из кэша
	return &pb.AuthoritiesListResponse{Items: authorities}, nil
}

func (s *server) GetAuthoritiesAll(ctx context.Context, _ *pb.Empty) (*pb.AuthoritiesAllListResponse, error) {
	// Проверяем, есть ли данные в кэше Redis
	val, err := s.redis.Get(ctx, "Countries").Result()
	if err == redis.Nil {
		// Данные не найдены в кэше, запрашиваем из базы данных
		query := `
            SELECT 
				[t1].[ID],
				[t1].[Code],
				[t1].[Name]
      		FROM [dbo].[Countries] [t1]
			WHERE [t1].[ID] != 2000
        `
		rows, err := s.db.Query(query)
		if err != nil {
			return nil, err
		}
		defer rows.Close()

		var AuthoritiesAll []*pb.GetAuthoritiesAll
		for rows.Next() {
			var p pb.GetAuthoritiesAll
			if err := rows.Scan(&p.ID, &p.Code, &p.Name); err != nil {
				return nil, err
			}
			AuthoritiesAll = append(AuthoritiesAll, &p)
		}

		if err := rows.Err(); err != nil {
			return nil, err
		}

		// Сериализуем данные в JSON перед сохранением в Redis
		AuthoritiesAllJSON, err := json.Marshal(AuthoritiesAll)
		if err != nil {
			log.Printf("Ошибка при сериализации данных: %v", err)
			return nil, err
		}

		err = s.redis.Set(ctx, "Countries", AuthoritiesAllJSON, 0).Err()
		if err != nil {
			log.Printf("Ошибка при сохранении данных в Redis: %v", err)
		}

		return &pb.AuthoritiesAllListResponse{Items: AuthoritiesAll}, nil
	} else if err != nil {
		return nil, err
	}

	// Данные найдены в кэше, десериализуем их
	var AuthoritiesAll []*pb.GetAuthoritiesAll
	err = json.Unmarshal([]byte(val), &AuthoritiesAll)
	if err != nil {
		log.Printf("Ошибка при десериализации данных из Redis: %v", err)
		return nil, err
	}

	// Возвращаем данные из кэша
	return &pb.AuthoritiesAllListResponse{Items: AuthoritiesAll}, nil
}

func (s *server) GetInspectors(ctx context.Context, AuthUserName *pb.GetInspector) (*pb.InspectorsResponse, error) {
	// Проверяем, есть ли данные в кэше Redis
	val, err := s.redis.Get(ctx, "Inspectors").Result()
	if err == redis.Nil {
		// Данные не найдены в кэше, запрашиваем из базы данных
		query := `
			SELECT 
				[t1].[Port],   
		 		[t1].[IdInsp],
         		[t1].[Fam]+' '+ [t1].[Name]+' '+ [t1].[Name2],
         		[t5].[District],
         		[t7].Code,
         		[t1].Name3,
         		'yes'
      		FROM [dbo].[Inspectors]  [t1]
				INNER JOIN [dbo].[PortsMOUs] 		[t2] ON [t1].[Port] = [t2].[Port]
				INNER JOIN [dbo].[AccessToMOUs] 	[t0] ON [t2].[MOU] = [t0].[MOU]        
				LEFT  JOIN [dbo].[DistrictsPorts] 	[t5] ON [t1].[Port]= [t5].[Port]
				LEFT  JOIN [dbo].[AccessToPorts] 	[t6] ON [t1].[Port] = [t6].[Port] 
																AND [t6].[Login] = @AuthUserName
				LEFT  JOIN [dbo].[Ports] 			[t7] ON [t6].Port = [t7].ID 
        	WHERE [t0].[Login] = @AuthUserName

         	UNION
        
			SELECT DISTINCT
				[t4].[ID],
				[t0].[IdInsp],
				[t0].[Fam]+' '+ [t0].[Name]+' '+ [t0].[Name2],
				[t1].[ID],
				[t4].[Code],
				[t0].[Name3],
				'yes'
			FROM [dbo].[Inspectors] [t0] 
				INNER JOIN [dbo].[Districts] 		[t1] ON [t0].[District] = [t1].[ID] 
				INNER JOIN [dbo].[DistrictsPorts] 	[t2] ON [t1].[ID] = [t2].[District]
				INNER JOIN [dbo].[PortsMOUs] 		[t3] ON [t2].[Port] = [t3].[Port]
				INNER JOIN [dbo].[Ports] 			[t4] ON [t2].[Port] = [t4].[ID]
				INNER JOIN [dbo].[MOUs] 			[t5] ON [t3].[MOU] = [t5].[ID]
		`

		rows, err := s.db.QueryContext(ctx, query,
			sql.Named("AuthUserName", AuthUserName.Login),
		)
		if err != nil {
			return nil, err
		}
		defer rows.Close()

		var inspectors []*pb.GetInspectors
		for rows.Next() {
			var p pb.GetInspectors
			var district sql.NullString
			if err := rows.Scan(&p.IDport, &p.ID, &p.Name, &district, &p.Code, &p.Name3, &p.Active); err != nil {
				return nil, err
			}

			if district.Valid {
				p.District = district.String
			} else {
				p.District = ""
			}

			inspectors = append(inspectors, &p)
		}

		if err := rows.Err(); err != nil {
			return nil, err
		}

		// Сериализуем данные в JSON перед сохранением в Redis
		inspectorsJSON, err := json.Marshal(inspectors)
		if err != nil {
			log.Printf("Ошибка при сериализации данных: %v", err)
			return nil, err
		}

		// Сохраняем данные в Redis на 10 минут
		err = s.redis.Set(ctx, "Inspectors", inspectorsJSON, 10*time.Minute).Err()
		if err != nil {
			log.Printf("Ошибка при сохранении данных в Redis: %v", err)
		}

		return &pb.InspectorsResponse{Items: inspectors}, nil
	} else if err != nil {
		return nil, err
	}

	// Данные найдены в кэше, десериализуем их
	var inspectors []*pb.GetInspectors
	err = json.Unmarshal([]byte(val), &inspectors)
	if err != nil {
		log.Printf("Ошибка при десериализации данных из Redis: %v", err)
		return nil, err
	}

	// Возвращаем данные из кэша
	return &pb.InspectorsResponse{Items: inspectors}, nil
}

func (s *server) GetDistricts(ctx context.Context, _ *pb.Empty) (*pb.DistrictsResponse, error) {
	// Попробуем получить данные из Redis
	val, err := s.redis.Get(ctx, "Districts").Result()
	if err != nil {
		// Данные не найдены в кэше, запрашиваем из базы данных
		query := `
			SELECT DISTINCT
				[t1].[ID],
				[t1].[Name],
				[t5].[Code],
				[t4].[Country],
				CASE [t1].[Active] WHEN 1 THEN 'yes' ELSE 'no' END
			FROM [dbo].[Districts] t1
				INNER JOIN [dbo].[DistrictsPorts] [t2] ON [t1].[ID] = [t2].[District]
				INNER JOIN [dbo].[PortsMOUs] [t3] ON [t2].[Port] = [t3].[Port]
				INNER JOIN [dbo].[Ports] [t4] ON [t2].[Port] = [t4].[ID]
				INNER JOIN [dbo].[MOUs] [t5] ON [t3].[MOU] = [t5].[ID]
				ORDER BY ID
		`
		rows, err := s.db.Query(query)
		if err != nil {
			return nil, err
		}
		defer rows.Close()

		var districts []*pb.Districts
		for rows.Next() {
			var f pb.Districts
			if err := rows.Scan(&f.ID, &f.Name, &f.MOU, &f.Country, &f.Active); err != nil {
				return nil, err
			}
			districts = append(districts, &f)
		}

		if err := rows.Err(); err != nil {
			return nil, err
		}

		// Сериализуем данные в JSON перед сохранением в Redis
		districtsJSON, err := json.Marshal(districts)
		if err != nil {
			log.Printf("Ошибка при сериализации данных: %v", err)
			return nil, err
		}

		err = s.redis.Set(ctx, "Districts", districtsJSON, 0).Err()
		if err != nil {
			log.Printf("Ошибка при сохранении данных в Redis: %v", err)
		}

		return &pb.DistrictsResponse{Items: districts}, nil
	} else if err != nil {
		return nil, err
	}

	// Данные найдены в кэше, десериализуем их
	var districts []*pb.Districts
	err = json.Unmarshal([]byte(val), &districts)
	if err != nil {
		log.Printf("Ошибка при десериализации данных из Redis: %v", err)
		return nil, err
	}

	// Возвращаем данные из кэша
	return &pb.DistrictsResponse{Items: districts}, nil
}

func (s *server) GetPortsAll(ctx context.Context, _ *pb.Empty) (*pb.PortsAllResponse, error) {
	// Попробуем получить данные из Redis
	val, err := s.redis.Get(ctx, "PortsAll").Result()
	if err != nil {
		// Данные не найдены в кэше, запрашиваем из базы данных
		query := `
			SELECT 
				[t1].[ID],
                [t1].[Code],
                [t1].[Name],
                [t3].[Code],
                [t4].[Code],
                [t5].[District],
                CASE [t1].[Active] WHEN 1 THEN 'yes' ELSE 'no' END
            FROM [dbo].[Ports] [t1]
                INNER JOIN [dbo].[PortsMOUs] 		[t2] ON [t1].[ID] = [t2].[Port]
                INNER JOIN [dbo].[MOUs] 			[t3] ON [t2].[MOU] = [t3].[ID]
                INNER JOIN [dbo].[Countries] 		[t4] ON [t1].[Country] = [t4].[ID]
                LEFT JOIN  [dbo].[DistrictsPorts] 	[t5] ON [t1].[ID] = [t5].[Port]
		`
		rows, err := s.db.Query(query)
		if err != nil {
			return nil, err
		}
		defer rows.Close()

		var PortsAll []*pb.PortsAll
		for rows.Next() {
			var f pb.PortsAll
			var district sql.NullString
			if err := rows.Scan(&f.ID, &f.Code, &f.Name, &f.MOU, &f.Country, &district, &f.Active); err != nil {
				return nil, err
			}

			if district.Valid {
				f.District = district.String
			} else {
				f.District = ""
			}

			PortsAll = append(PortsAll, &f)
		}

		if err := rows.Err(); err != nil {
			return nil, err
		}

		// Сериализуем данные в JSON перед сохранением в Redis
		PortsAllJSON, err := json.Marshal(PortsAll)
		if err != nil {
			log.Printf("Ошибка при сериализации данных: %v", err)
			return nil, err
		}

		err = s.redis.Set(ctx, "PortsAll", PortsAllJSON, 0).Err()
		if err != nil {
			log.Printf("Ошибка при сохранении данных в Redis: %v", err)
		}

		return &pb.PortsAllResponse{Items: PortsAll}, nil
	} else if err != nil {
		return nil, err
	}

	// Данные найдены в кэше, десериализуем их
	var PortsAll []*pb.PortsAll
	err = json.Unmarshal([]byte(val), &PortsAll)
	if err != nil {
		log.Printf("Ошибка при десериализации данных из Redis: %v", err)
		return nil, err
	}

	// Возвращаем данные из кэша
	return &pb.PortsAllResponse{Items: PortsAll}, nil
}

func (s *server) GetPorts(ctx context.Context, AuthUserName *pb.GetPort) (*pb.PortsResponse, error) {
	// Проверяем, есть ли данные в кэше Redis
	val, err := s.redis.Get(ctx, "Ports").Result()
	if err == redis.Nil {
		// Данные не найдены в кэше, запрашиваем из базы данных
		query := `
			SELECT 
				[t1].[ID],
        		[t1].[Code],
        		[t1].[Name],
        		[t3].[Code],
        		[t4].[Code],
        		[t5].[District],
        		CASE [t6].[Inherit] WHEN 1 THEN 1 ELSE 0 END,
        		CASE [t1].[Active] WHEN 1 THEN 'yes' ELSE 'no' END
      		FROM [dbo].[Ports] [t1]
				INNER JOIN [dbo].[PortsMOUs] 		[t2] ON [t1].[ID] = [t2].[Port]
				INNER JOIN [dbo].[AccessToMOUs] 	[t0] ON [t2].[MOU] = [t0].[MOU]
				INNER JOIN [dbo].[MOUs] 			[t3] ON [t2].[MOU] = [t3].[ID]
				INNER JOIN [dbo].[Countries] 		[t4] ON [t1].[Country] = [t4].[ID]
				LEFT  JOIN [dbo].[DistrictsPorts] 	[t5] ON [t1].[ID] = [t5].[Port]
				LEFT  JOIN [dbo].[AccessToPorts] 	[t6] ON [t1].[ID] = [t6].[Port] 
																AND [t6].[Login] = @AuthUserName
			WHERE [t0].[Login] = @AuthUserName
		`

		rows, err := s.db.QueryContext(ctx, query,
			sql.Named("AuthUserName", AuthUserName.Login),
		)
		if err != nil {
			return nil, err
		}
		defer rows.Close()

		var ports []*pb.GetPorts
		for rows.Next() {
			var p pb.GetPorts
			var district sql.NullString
			if err := rows.Scan(&p.ID, &p.Code, &p.Name, &p.MOU, &p.Country, &district, &p.Inherit, &p.Active); err != nil {
				return nil, err
			}

			if district.Valid {
				p.District = district.String
			} else {
				p.District = ""
			}

			ports = append(ports, &p)
		}

		if err := rows.Err(); err != nil {
			return nil, err
		}

		// Сериализуем данные в JSON перед сохранением в Redis
		portsJSON, err := json.Marshal(ports)
		if err != nil {
			log.Printf("Ошибка при сериализации данных: %v", err)
			return nil, err
		}

		// Сохраняем данные в Redis на 10 минут
		err = s.redis.Set(ctx, "Ports", portsJSON, 10*time.Minute).Err()
		if err != nil {
			log.Printf("Ошибка при сохранении данных в Redis: %v", err)
		}

		return &pb.PortsResponse{Items: ports}, nil
	} else if err != nil {
		return nil, err
	}

	// Данные найдены в кэше, десериализуем их
	var ports []*pb.GetPorts
	err = json.Unmarshal([]byte(val), &ports)
	if err != nil {
		log.Printf("Ошибка при десериализации данных из Redis: %v", err)
		return nil, err
	}

	// Возвращаем данные из кэша
	return &pb.PortsResponse{Items: ports}, nil
}

func (s *server) GetFlags(ctx context.Context, _ *pb.Empty) (*pb.FlagListResponse, error) {
	// Попробуем получить данные из Redis
	val, err := s.redis.Get(ctx, "Countries(Flags)").Result()
	if err != nil {
		// Данные не найдены в кэше, запрашиваем из базы данных
		query := `
			SELECT
				[ID],
				[Code],
				[Name],
				CASE [Active] WHEN 1 THEN 'yes' ELSE 'no' END
			FROM [Countries]
			WHERE [Flag] = 1
		`
		rows, err := s.db.Query(query)
		if err != nil {
			return nil, err
		}
		defer rows.Close()

		var flags []*pb.Flag
		for rows.Next() {
			var f pb.Flag
			if err := rows.Scan(&f.ID, &f.Code, &f.Name, &f.Active); err != nil {
				return nil, err
			}
			flags = append(flags, &f)
		}

		if err := rows.Err(); err != nil {
			return nil, err
		}

		// Сериализуем данные в JSON перед сохранением в Redis
		flagsJSON, err := json.Marshal(flags)
		if err != nil {
			log.Printf("Ошибка при сериализации данных: %v", err)
			return nil, err
		}

		err = s.redis.Set(ctx, "Countries(Flags)", flagsJSON, 0).Err()
		if err != nil {
			log.Printf("Ошибка при сохранении данных в Redis: %v", err)
		}

		return &pb.FlagListResponse{Items: flags}, nil
	} else if err != nil {
		return nil, err
	}

	// Данные найдены в кэше, десериализуем их
	var flags []*pb.Flag
	err = json.Unmarshal([]byte(val), &flags)
	if err != nil {
		log.Printf("Ошибка при десериализации данных из Redis: %v", err)
		return nil, err
	}

	// Возвращаем данные из кэша
	return &pb.FlagListResponse{Items: flags}, nil
}

func (s *server) GetTypes(ctx context.Context, _ *pb.Empty) (*pb.TypesResponse, error) {
	// Попробуем получить данные из Redis
	val, err := s.redis.Get(ctx, "ShipTypes").Result()
	if err != nil {
		// Данные не найдены в кэше, запрашиваем из базы данных
		query := `
			SELECT 
				[Code],
        		[Name],
        		CASE [Active] WHEN 1 THEN 'yes' ELSE 'no' END
      		FROM [dbo].[ShipTypes]
		`
		rows, err := s.db.Query(query)
		if err != nil {
			return nil, err
		}
		defer rows.Close()

		var Type []*pb.Type
		for rows.Next() {
			var f pb.Type
			if err := rows.Scan(&f.Code, &f.Name, &f.Active); err != nil {
				return nil, err
			}
			Type = append(Type, &f)
		}

		if err := rows.Err(); err != nil {
			return nil, err
		}

		// Сериализуем данные в JSON перед сохранением в Redis
		TypeJSON, err := json.Marshal(Type)
		if err != nil {
			log.Printf("Ошибка при сериализации данных: %v", err)
			return nil, err
		}

		err = s.redis.Set(ctx, "ShipTypes", TypeJSON, 0).Err()
		if err != nil {
			log.Printf("Ошибка при сохранении данных в Redis: %v", err)
		}

		return &pb.TypesResponse{Items: Type}, nil
	} else if err != nil {
		return nil, err
	}

	// Данные найдены в кэше, десериализуем их
	var Type []*pb.Type
	err = json.Unmarshal([]byte(val), &Type)
	if err != nil {
		log.Printf("Ошибка при десериализации данных из Redis: %v", err)
		return nil, err
	}

	// Возвращаем данные из кэша
	return &pb.TypesResponse{Items: Type}, nil
}

func (s *server) GetAreas(ctx context.Context, _ *pb.Empty) (*pb.AreasResponse, error) {
	// Попробуем получить данные из Redis
	val, err := s.redis.Get(ctx, "NavigationsArea").Result()
	if err != nil {
		// Данные не найдены в кэше, запрашиваем из базы данных
		query := `
			SELECT
				[ID],
                [Name]
            FROM [dbo].[NavigationsArea]
		`
		rows, err := s.db.Query(query)
		if err != nil {
			return nil, err
		}
		defer rows.Close()

		var Areas []*pb.Areas
		for rows.Next() {
			var f pb.Areas
			if err := rows.Scan(&f.ID, &f.Name); err != nil {
				return nil, err
			}
			Areas = append(Areas, &f)
		}

		if err := rows.Err(); err != nil {
			return nil, err
		}

		// Сериализуем данные в JSON перед сохранением в Redis
		AreasJSON, err := json.Marshal(Areas)
		if err != nil {
			log.Printf("Ошибка при сериализации данных: %v", err)
			return nil, err
		}

		err = s.redis.Set(ctx, "NavigationsArea", AreasJSON, 0).Err()
		if err != nil {
			log.Printf("Ошибка при сохранении данных в Redis: %v", err)
		}

		return &pb.AreasResponse{Items: Areas}, nil
	} else if err != nil {
		return nil, err
	}

	// Данные найдены в кэше, десериализуем их
	var Areas []*pb.Areas
	err = json.Unmarshal([]byte(val), &Areas)
	if err != nil {
		log.Printf("Ошибка при десериализации данных из Redis: %v", err)
		return nil, err
	}

	// Возвращаем данные из кэша
	return &pb.AreasResponse{Items: Areas}, nil
}

func (s *server) GetClasses(ctx context.Context, _ *pb.Empty) (*pb.ClassesResponse, error) {
	// Попробуем получить данные из Redis
	val, err := s.redis.Get(ctx, "Classes").Result()
	if err != nil {
		// Данные не найдены в кэше, запрашиваем из базы данных
		query := `
			SELECT 
				[Code],
        		[Name],
				[ClassCode],
        		CASE [Active] WHEN 1 THEN 'yes' ELSE 'no' END
      		FROM [dbo].[Classes]
		`
		rows, err := s.db.Query(query)
		if err != nil {
			return nil, err
		}
		defer rows.Close()

		var Classes []*pb.Classes
		for rows.Next() {
			var f pb.Classes
			if err := rows.Scan(&f.Code, &f.Name, &f.ClassCode, &f.Active); err != nil {
				return nil, err
			}
			Classes = append(Classes, &f)
		}

		if err := rows.Err(); err != nil {
			return nil, err
		}

		// Сериализуем данные в JSON перед сохранением в Redis
		ClassesJSON, err := json.Marshal(Classes)
		if err != nil {
			log.Printf("Ошибка при сериализации данных: %v", err)
			return nil, err
		}

		err = s.redis.Set(ctx, "Classes", ClassesJSON, 0).Err()
		if err != nil {
			log.Printf("Ошибка при сохранении данных в Redis: %v", err)
		}

		return &pb.ClassesResponse{Items: Classes}, nil
	} else if err != nil {
		return nil, err
	}

	// Данные найдены в кэше, десериализуем их
	var Classes []*pb.Classes
	err = json.Unmarshal([]byte(val), &Classes)
	if err != nil {
		log.Printf("Ошибка при десериализации данных из Redis: %v", err)
		return nil, err
	}

	// Возвращаем данные из кэша
	return &pb.ClassesResponse{Items: Classes}, nil
}

func (s *server) GetCertificateCodes(ctx context.Context, _ *pb.Empty) (*pb.CertificateCodesResponse, error) {
	// Попробуем получить данные из Redis
	val, err := s.redis.Get(ctx, "CertificateCodes").Result()
	if err != nil {
		// Данные не найдены в кэше, запрашиваем из базы данных
		query := `
			SELECT 
				[Code],
        		[Name],
        		CASE [Active] WHEN 1 THEN 'yes' ELSE 'no' END
      		FROM [dbo].[CertificateCodes]
		`
		rows, err := s.db.Query(query)
		if err != nil {
			return nil, err
		}
		defer rows.Close()

		var CertificateCode []*pb.CertificateCode
		for rows.Next() {
			var f pb.CertificateCode
			if err := rows.Scan(&f.Code, &f.Name, &f.Active); err != nil {
				return nil, err
			}
			CertificateCode = append(CertificateCode, &f)
		}

		if err := rows.Err(); err != nil {
			return nil, err
		}

		// Сериализуем данные в JSON перед сохранением в Redis
		CertificateCodeJSON, err := json.Marshal(CertificateCode)
		if err != nil {
			log.Printf("Ошибка при сериализации данных: %v", err)
			return nil, err
		}

		err = s.redis.Set(ctx, "CertificateCodes", CertificateCodeJSON, 0).Err()
		if err != nil {
			log.Printf("Ошибка при сохранении данных в Redis: %v", err)
		}

		return &pb.CertificateCodesResponse{Items: CertificateCode}, nil
	} else if err != nil {
		return nil, err
	}

	// Данные найдены в кэше, десериализуем их
	var CertificateCode []*pb.CertificateCode
	err = json.Unmarshal([]byte(val), &CertificateCode)
	if err != nil {
		log.Printf("Ошибка при десериализации данных из Redis: %v", err)
		return nil, err
	}

	// Возвращаем данные из кэша
	return &pb.CertificateCodesResponse{Items: CertificateCode}, nil
}

func (s *server) GetConventions(ctx context.Context, _ *pb.Empty) (*pb.ConventionsListResponse, error) {
	// Проверяем, есть ли данные в кэше Redis
	val, err := s.redis.Get(ctx, "DeficiencyConventions").Result()
	if err == redis.Nil {
		// Данные не найдены в кэше, запрашиваем из базы данных
		query := `
			SELECT
				[Code], 
				[Name]
			FROM [DeficiencyConventions]
			WHERE [Active] = 1
		`
		rows, err := s.db.Query(query)
		if err != nil {
			return nil, err
		}
		defer rows.Close()

		var conventions []*pb.Conventions
		for rows.Next() {
			var p pb.Conventions
			if err := rows.Scan(&p.Code, &p.Name); err != nil {
				return nil, err
			}
			conventions = append(conventions, &p)
		}

		if err := rows.Err(); err != nil {
			return nil, err
		}

		// Сериализуем данные в JSON перед сохранением в Redis
		conventionsJSON, err := json.Marshal(conventions)
		if err != nil {
			log.Printf("Ошибка при сериализации данных: %v", err)
			return nil, err
		}

		err = s.redis.Set(ctx, "DeficiencyConventions", conventionsJSON, 0).Err()
		if err != nil {
			log.Printf("Ошибка при сохранении данных в Redis: %v", err)
		}

		return &pb.ConventionsListResponse{Items: conventions}, nil
	} else if err != nil {
		return nil, err
	}

	// Данные найдены в кэше, десериализуем их
	var conventions []*pb.Conventions
	err = json.Unmarshal([]byte(val), &conventions)
	if err != nil {
		log.Printf("Ошибка при десериализации данных из Redis: %v", err)
		return nil, err
	}

	// Возвращаем данные из кэша
	return &pb.ConventionsListResponse{Items: conventions}, nil
}

func (s *server) GetReferences(ctx context.Context, _ *pb.Empty) (*pb.ReferencesResponse, error) {
	// Попробуем получить данные из Redis
	val, err := s.redis.Get(ctx, "Reference").Result()
	if err != nil {
		// Данные не найдены в кэше, запрашиваем из базы данных
		query := `
			SELECT 
				[Code],
        		[Name],
        		'yes'
      		FROM [dbo].[References]
		`
		rows, err := s.db.Query(query)
		if err != nil {
			return nil, err
		}
		defer rows.Close()

		var Reference []*pb.Reference
		for rows.Next() {
			var f pb.Reference
			if err := rows.Scan(&f.Code, &f.Name, &f.Active); err != nil {
				return nil, err
			}
			Reference = append(Reference, &f)
		}

		if err := rows.Err(); err != nil {
			return nil, err
		}

		// Сериализуем данные в JSON перед сохранением в Redis
		ReferenceJSON, err := json.Marshal(Reference)
		if err != nil {
			log.Printf("Ошибка при сериализации данных: %v", err)
			return nil, err
		}

		err = s.redis.Set(ctx, "Reference", ReferenceJSON, 0).Err()
		if err != nil {
			log.Printf("Ошибка при сохранении данных в Redis: %v", err)
		}

		return &pb.ReferencesResponse{Items: Reference}, nil
	} else if err != nil {
		return nil, err
	}

	// Данные найдены в кэше, десериализуем их
	var Reference []*pb.Reference
	err = json.Unmarshal([]byte(val), &Reference)
	if err != nil {
		log.Printf("Ошибка при десериализации данных из Redis: %v", err)
		return nil, err
	}

	// Возвращаем данные из кэша
	return &pb.ReferencesResponse{Items: Reference}, nil
}

func (s *server) GetDeficiencyGroups(ctx context.Context, _ *pb.Empty) (*pb.DeficiencyGroupsResponse, error) {
	// Попробуем получить данные из Redis
	val, err := s.redis.Get(ctx, "DeficiencyGroups").Result()
	if err != nil {
		// Данные не найдены в кэше, запрашиваем из базы данных
		query := `
			SELECT 
				[Code],
                [Name],
                CASE [Active] WHEN 1 THEN 'yes' ELSE 'no' END
            FROM [dbo].[DeficiencyGroups]
		`
		rows, err := s.db.Query(query)
		if err != nil {
			return nil, err
		}
		defer rows.Close()

		var DeficiencyGroup []*pb.DeficiencyGroup
		for rows.Next() {
			var f pb.DeficiencyGroup
			if err := rows.Scan(&f.Code, &f.Name, &f.Active); err != nil {
				return nil, err
			}
			DeficiencyGroup = append(DeficiencyGroup, &f)
		}

		if err := rows.Err(); err != nil {
			return nil, err
		}

		// Сериализуем данные в JSON перед сохранением в Redis
		DeficiencyGroupJSON, err := json.Marshal(DeficiencyGroup)
		if err != nil {
			log.Printf("Ошибка при сериализации данных: %v", err)
			return nil, err
		}

		err = s.redis.Set(ctx, "DeficiencyGroups", DeficiencyGroupJSON, 0).Err()
		if err != nil {
			log.Printf("Ошибка при сохранении данных в Redis: %v", err)
		}

		return &pb.DeficiencyGroupsResponse{Items: DeficiencyGroup}, nil
	} else if err != nil {
		return nil, err
	}

	// Данные найдены в кэше, десериализуем их
	var DeficiencyGroup []*pb.DeficiencyGroup
	err = json.Unmarshal([]byte(val), &DeficiencyGroup)
	if err != nil {
		log.Printf("Ошибка при десериализации данных из Redis: %v", err)
		return nil, err
	}

	// Возвращаем данные из кэша
	return &pb.DeficiencyGroupsResponse{Items: DeficiencyGroup}, nil
}

func (s *server) GetDeficiencyCodes(ctx context.Context, _ *pb.Empty) (*pb.DeficiencyCodesResponse, error) {
	// Попробуем получить данные из Redis
	val, err := s.redis.Get(ctx, "DeficiencyCodes").Result()
	if err != nil {
		// Данные не найдены в кэше, запрашиваем из базы данных
		query := `
			SELECT 
				[Code],
                [Name],
                [DefaultConvention],
                [Convention1],
                [Convention2],
                [Convention3],
                CASE [Active] WHEN 1 THEN 'yes' ELSE 'no' END
            FROM [dbo].[DeficiencyCodes]
		`
		rows, err := s.db.Query(query)
		if err != nil {
			return nil, err
		}
		defer rows.Close()

		var DeficiencyCode []*pb.DeficiencyCode
		for rows.Next() {
			var f pb.DeficiencyCode
			var DefaultConvention sql.NullString
			var Convention1 sql.NullString
			var Convention2 sql.NullString
			var Convention3 sql.NullString
			if err := rows.Scan(&f.Code, &f.Name, &DefaultConvention, &Convention1, &Convention2, &Convention3, &f.Active); err != nil {
				return nil, err
			}

			if DefaultConvention.Valid {
				f.DefaultConvention = DefaultConvention.String
			} else {
				f.DefaultConvention = ""
			}
			if Convention1.Valid {
				f.Convention1 = Convention1.String
			} else {
				f.Convention1 = ""
			}
			if Convention2.Valid {
				f.Convention2 = Convention2.String
			} else {
				f.Convention2 = ""
			}
			if Convention3.Valid {
				f.Convention3 = Convention3.String
			} else {
				f.Convention3 = ""
			}

			DeficiencyCode = append(DeficiencyCode, &f)
		}

		if err := rows.Err(); err != nil {
			return nil, err
		}

		// Сериализуем данные в JSON перед сохранением в Redis
		DeficiencyCodeJSON, err := json.Marshal(DeficiencyCode)
		if err != nil {
			log.Printf("Ошибка при сериализации данных: %v", err)
			return nil, err
		}

		err = s.redis.Set(ctx, "DeficiencyCodes", DeficiencyCodeJSON, 0).Err()
		if err != nil {
			log.Printf("Ошибка при сохранении данных в Redis: %v", err)
		}

		return &pb.DeficiencyCodesResponse{Items: DeficiencyCode}, nil
	} else if err != nil {
		return nil, err
	}

	// Данные найдены в кэше, десериализуем их
	var DeficiencyCode []*pb.DeficiencyCode
	err = json.Unmarshal([]byte(val), &DeficiencyCode)
	if err != nil {
		log.Printf("Ошибка при десериализации данных из Redis: %v", err)
		return nil, err
	}

	// Возвращаем данные из кэша
	return &pb.DeficiencyCodesResponse{Items: DeficiencyCode}, nil
}

func (s *server) GetDeficiencyActions(ctx context.Context, _ *pb.Empty) (*pb.DeficiencyActionsResponse, error) {
	// Попробуем получить данные из Redis
	val, err := s.redis.Get(ctx, "DeficiencyActions").Result()
	if err != nil {
		// Данные не найдены в кэше, запрашиваем из базы данных
		query := `
			SELECT 
				[Code],
                [Name],
                CASE [Active] WHEN 1 THEN 'yes' ELSE 'no' END
            FROM [dbo].[DeficiencyActions]
		`
		rows, err := s.db.Query(query)
		if err != nil {
			return nil, err
		}
		defer rows.Close()

		var DeficiencyAction []*pb.DeficiencyAction
		for rows.Next() {
			var f pb.DeficiencyAction
			if err := rows.Scan(&f.Code, &f.Name, &f.Active); err != nil {
				return nil, err
			}
			DeficiencyAction = append(DeficiencyAction, &f)
		}

		if err := rows.Err(); err != nil {
			return nil, err
		}

		// Сериализуем данные в JSON перед сохранением в Redis
		DeficiencyActionJSON, err := json.Marshal(DeficiencyAction)
		if err != nil {
			log.Printf("Ошибка при сериализации данных: %v", err)
			return nil, err
		}

		err = s.redis.Set(ctx, "DeficiencyActions", DeficiencyActionJSON, 0).Err()
		if err != nil {
			log.Printf("Ошибка при сохранении данных в Redis: %v", err)
		}

		return &pb.DeficiencyActionsResponse{Items: DeficiencyAction}, nil
	} else if err != nil {
		return nil, err
	}

	// Данные найдены в кэше, десериализуем их
	var DeficiencyAction []*pb.DeficiencyAction
	err = json.Unmarshal([]byte(val), &DeficiencyAction)
	if err != nil {
		log.Printf("Ошибка при десериализации данных из Redis: %v", err)
		return nil, err
	}

	// Возвращаем данные из кэша
	return &pb.DeficiencyActionsResponse{Items: DeficiencyAction}, nil
}

func (s *server) GetCic(ctx context.Context, _ *pb.Empty) (*pb.CicResponse, error) {
	// Попробуем получить данные из Redis
	val, err := s.redis.Get(ctx, "cic.Title(CIC)").Result()
	if err != nil {
		// Данные не найдены в кэше, запрашиваем из базы данных
		query := `
			SELECT 
				[ID],
				[Name],
				[From],
				[To]
  			FROM [cic].[Title]
		`
		rows, err := s.db.Query(query)
		if err != nil {
			return nil, err
		}
		defer rows.Close()

		var Cic []*pb.Cic
		for rows.Next() {
			var f pb.Cic
			if err := rows.Scan(&f.ID, &f.Name, &f.From, &f.To); err != nil {
				return nil, err
			}
			Cic = append(Cic, &f)
		}

		if err := rows.Err(); err != nil {
			return nil, err
		}

		// Сериализуем данные в JSON перед сохранением в Redis
		CicJSON, err := json.Marshal(Cic)
		if err != nil {
			log.Printf("Ошибка при сериализации данных: %v", err)
			return nil, err
		}

		err = s.redis.Set(ctx, "cic.Title(CIC)", CicJSON, 0).Err()
		if err != nil {
			log.Printf("Ошибка при сохранении данных в Redis: %v", err)
		}

		return &pb.CicResponse{Items: Cic}, nil
	} else if err != nil {
		return nil, err
	}

	// Данные найдены в кэше, десериализуем их
	var Cic []*pb.Cic
	err = json.Unmarshal([]byte(val), &Cic)
	if err != nil {
		log.Printf("Ошибка при десериализации данных из Redis: %v", err)
		return nil, err
	}

	// Возвращаем данные из кэша
	return &pb.CicResponse{Items: Cic}, nil
}

func (s *server) GetInspectionActions(ctx context.Context, _ *pb.Empty) (*pb.InspectionActionsResponse, error) {
	// Попробуем получить данные из Redis
	val, err := s.redis.Get(ctx, "InspectionActions").Result()
	if err != nil {
		// Данные не найдены в кэше, запрашиваем из базы данных
		query := `
			SELECT 
				[Code],
                [Name],
                CASE [Active] WHEN 1 THEN 'yes' ELSE 'no' END
            FROM [dbo].[InspectionActions]
		`
		rows, err := s.db.Query(query)
		if err != nil {
			return nil, err
		}
		defer rows.Close()

		var InspectionActions []*pb.InspectionActions
		for rows.Next() {
			var f pb.InspectionActions
			if err := rows.Scan(&f.Code, &f.Name, &f.Active); err != nil {
				return nil, err
			}
			InspectionActions = append(InspectionActions, &f)
		}

		if err := rows.Err(); err != nil {
			return nil, err
		}

		// Сериализуем данные в JSON перед сохранением в Redis
		InspectionActionsJSON, err := json.Marshal(InspectionActions)
		if err != nil {
			log.Printf("Ошибка при сериализации данных: %v", err)
			return nil, err
		}

		err = s.redis.Set(ctx, "InspectionActions", InspectionActionsJSON, 0).Err()
		if err != nil {
			log.Printf("Ошибка при сохранении данных в Redis: %v", err)
		}

		return &pb.InspectionActionsResponse{Items: InspectionActions}, nil
	} else if err != nil {
		return nil, err
	}

	// Данные найдены в кэше, десериализуем их
	var InspectionActions []*pb.InspectionActions
	err = json.Unmarshal([]byte(val), &InspectionActions)
	if err != nil {
		log.Printf("Ошибка при десериализации данных из Redis: %v", err)
		return nil, err
	}

	// Возвращаем данные из кэша
	return &pb.InspectionActionsResponse{Items: InspectionActions}, nil
}

func (s *server) GetUserPorts(ctx context.Context, AuthUserName *pb.UserPortsName) (*pb.UserPortsResponse, error) {
	// Проверяем, есть ли данные в кэше Redis
	val, err := s.redis.Get(ctx, "Ports(UserPorts)").Result()
	if err == redis.Nil {
		// Данные не найдены в кэше, запрашиваем из базы данных
		query := `
			IF EXISTS (SELECT 1 FROM [dbo].[Users] WHERE Login = @AuthUserName AND Admin = 1)	
					SELECT		
						[ID],
						[Code],
						[Name]
					FROM [dbo].[Ports] T1
						INNER JOIN [dbo].[PortsMOUs] [t2] ON [t1].[ID] = [t2].[Port]
					WHERE [Active] = 1 
					UNION
					SELECT 
						'0',
						'0',
						'-- Все --'
					ORDER BY [Name] ASC
			ELSE 
				IF EXISTS (SELECT 1 FROM [dbo].[UsersRights] WHERE Login = @AuthUserName)
					IF(SELECT Authority FROM UsersRights WHERE Login = @AuthUserName) = 1144
						SELECT 
							T2.ID,
							T2.Code,
							T2.Name
						FROM Ports t2
						WHERE Country = 1144
						UNION
						SELECT 
							'0',
							'0',
							'-- Все --'
					IF (SELECT [District] FROM [UsersRights] WHERE [Login] = @AuthUserName) IS NOT NULL
						SELECT 
							T4.ID,
							T4.Code,
							T4.Name
						FROM [UsersRights] t1 
							INNER JOIN Districts t2 ON t2.ID = T1.District and t2.Active = 1
							INNER JOIN DistrictsPorts t3 ON t2.ID = t3.District
							INNER JOIN	[dbo].[Ports] T4 ON T4.ID = t3.Port
						WHERE T1.Login = @AuthUserName
						UNION
						SELECT 
							'0',
							'0',
							'-- Все --'
						ORDER BY	T4.Name ASC
					IF (SELECT [Port] FROM [UsersRights] WHERE [Login] = @AuthUserName) IS NOT NULL
						SELECT		T2.ID AS '@ID', T2.Code AS '@Code', T2.Name AS '@Name'
						FROM		[dbo].[UsersRights] T1
						INNER JOIN	[dbo].[Ports] T2 ON T2.ID = T1.Port
						INNER JOIN  [dbo].[PortsMOUs] T3 ON T2.[ID] = T3.[Port]
						WHERE		T1.Login = @AuthUserName
						UNION
						SELECT 
							'0',
							'0',
							'-- Все --'
						ORDER BY	Name ASC
		`
		rows, err := s.db.QueryContext(ctx, query,
			sql.Named("AuthUserName", AuthUserName.Login),
		)
		if err != nil {
			return nil, err
		}
		defer rows.Close()

		var UserPorts []*pb.UserPorts
		for rows.Next() {
			var p pb.UserPorts
			if err := rows.Scan(&p.ID, &p.Code, &p.Name); err != nil {
				return nil, err
			}
			UserPorts = append(UserPorts, &p)
		}

		if err := rows.Err(); err != nil {
			return nil, err
		}

		// Сериализуем данные в JSON перед сохранением в Redis
		UserPortsJSON, err := json.Marshal(UserPorts)
		if err != nil {
			log.Printf("Ошибка при сериализации данных: %v", err)
			return nil, err
		}

		// Сохраняем данные в Redis на 10 минут
		err = s.redis.Set(ctx, "Ports(UserPorts)", UserPortsJSON, 10*time.Minute).Err()
		if err != nil {
			log.Printf("Ошибка при сохранении данных в Redis: %v", err)
		}

		return &pb.UserPortsResponse{Items: UserPorts}, nil
	} else if err != nil {
		return nil, err
	}

	// Данные найдены в кэше, десериализуем их
	var UserPorts []*pb.UserPorts
	err = json.Unmarshal([]byte(val), &UserPorts)
	if err != nil {
		log.Printf("Ошибка при десериализации данных из Redis: %v", err)
		return nil, err
	}

	// Возвращаем данные из кэша
	return &pb.UserPortsResponse{Items: UserPorts}, nil
}

func main() {
	// Подключаемся к базе данных
	db, err := sql.Open("sqlserver", sqlConnStr)
	if err != nil {
		log.Fatalf("Ошибка подключения к базе данных: %v", err)
	}
	defer db.Close()

	// Проверяем подключение к базе данных
	err = db.Ping()
	if err != nil {
		log.Fatalf("Проверка подключения не удалась: %v", err)
	}

	// Подключаемся к Redis
	redisClient := redis.NewClient(&redis.Options{
		Addr: redisAddr,
	})
	_, err = redisClient.Ping(ctx).Result()
	if err != nil {
		log.Fatalf("Не удалось подключиться к Redis: %v", err)
	}

	// Запускаем сервер gRPC
	lis, err := net.Listen("tcp", port)
	if err != nil {
		log.Fatalf("Ошибка запуска сервера: %v", err)
	}

	s := grpc.NewServer()
	pb.RegisterDictionaryServiceServer(s, &server{db: db, redis: redisClient})

	// Регистрируем gRPC reflection для тестирования
	reflection.Register(s)

	// Запуск gRPC сервера в горутине
	go func() {
		fmt.Println("gRPC сервер запущен на порту", port)
		if err := s.Serve(lis); err != nil {
			log.Fatalf("Ошибка запуска gRPC сервера: %v", err)
		}
	}()

	// Настроим gRPC-Gateway
	mux := runtime.NewServeMux()
	opts := []grpc.DialOption{grpc.WithInsecure()}

	// Регистрируем gRPC Gateway
	err = pb.RegisterDictionaryServiceHandlerFromEndpoint(context.Background(), mux, "localhost:50051", opts)
	if err != nil {
		log.Fatalf("Ошибка регистрации gRPC Gateway: %v", err)
	}

	c := cors.New(cors.Options{
		AllowedOrigins: []string{"http://localhost:8080"}, // твой фронтенд
		AllowedMethods: []string{"GET", "POST", "PUT", "DELETE"},
		AllowedHeaders: []string{"Content-Type", "Authorization"},
	})

	handler := c.Handler(mux)

	// Запуск HTTP сервера для gRPC Gateway (порт 8080)
	httpServer := &http.Server{
		Addr:    httpPort,
		Handler: handler,
	}

	fmt.Println("HTTP сервер (gRPC Gateway) запущен на порту", httpPort)
	if err := httpServer.ListenAndServe(); err != nil {
		log.Fatalf("Ошибка запуска HTTP сервера: %v", err)
	}
}
