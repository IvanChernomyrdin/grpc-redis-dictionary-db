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
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"

	pb "gRPC_go_Redis/proto"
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

func (s *server) GetInspectionType(ctx context.Context, _ *pb.Empty) (*pb.InspectionTypesListResponse, error) {
	// Проверяем, есть ли данные в кэше Redis
	val, err := s.redis.Get(ctx, "inspectionTypes").Result()
	if err == redis.Nil {
		// Данные не найдены в кэше, запрашиваем из базы данных
		query := `
			SELECT 
				[Type],
         		[TypeName],
         		CASE WHEN [Type] = 3 THEN 'no' ELSE 'yes' END,
		 		CASE WHEN [Type] IN (0, 1) THEN 1 ELSE 0 END
      		FROM [dbo].[InspectionType]
		`
		rows, err := s.db.Query(query)
		if err != nil {
			return nil, err
		}
		defer rows.Close()

		var inspectionTypes []*pb.InspectionTypes
		for rows.Next() {
			var p pb.InspectionTypes
			if err := rows.Scan(&p.Code, &p.Name, &p.Active, &p.PhotosActive); err != nil {
				return nil, err
			}
			inspectionTypes = append(inspectionTypes, &p)
		}

		if err := rows.Err(); err != nil {
			return nil, err
		}

		// Сериализуем данные в JSON перед сохранением в Redis
		inspectionTypesJSON, err := json.Marshal(inspectionTypes)
		if err != nil {
			log.Printf("Ошибка при сериализации данных: %v", err)
			return nil, err
		}

		err = s.redis.Set(ctx, "inspectionTypes", inspectionTypesJSON, 0).Err()
		if err != nil {
			log.Printf("Ошибка при сохранении данных в Redis: %v", err)
		}

		return &pb.InspectionTypesListResponse{Items: inspectionTypes}, nil
	} else if err != nil {
		return nil, err
	}

	// Данные найдены в кэше, десериализуем их
	var inspectionTypes []*pb.InspectionTypes
	err = json.Unmarshal([]byte(val), &inspectionTypes)
	if err != nil {
		log.Printf("Ошибка при десериализации данных из Redis: %v", err)
		return nil, err
	}

	// Возвращаем данные из кэша
	return &pb.InspectionTypesListResponse{Items: inspectionTypes}, nil
}

func (s *server) GetInspectionDetention(ctx context.Context, _ *pb.Empty) (*pb.InspectionDetentionResponse, error) {
	// Проверяем, есть ли данные в кэше Redis
	val, err := s.redis.Get(ctx, "inspectionDetention").Result()
	if err == redis.Nil {
		// Данные не найдены в кэше, запрашиваем из базы данных
		query := `
				SELECT * FROM(
							SELECT 
								'Y' as 'Code',
								'Yes' as 'Name',
								'yes' as 'Active'
							UNION
							SELECT 
								'N' as 'Code',
								'No' as 'Name',
								'yes' as 'Active'
						) X
		`
		rows, err := s.db.Query(query)
		if err != nil {
			return nil, err
		}
		defer rows.Close()

		var inspectionDetention []*pb.InspectionDetention
		for rows.Next() {
			var p pb.InspectionDetention
			if err := rows.Scan(&p.Code, &p.Name, &p.Active); err != nil {
				return nil, err
			}
			inspectionDetention = append(inspectionDetention, &p)
		}

		if err := rows.Err(); err != nil {
			return nil, err
		}

		// Сериализуем данные в JSON перед сохранением в Redis
		inspectionDetentionJSON, err := json.Marshal(inspectionDetention)
		if err != nil {
			log.Printf("Ошибка при сериализации данных: %v", err)
			return nil, err
		}

		err = s.redis.Set(ctx, "inspectionDetention", inspectionDetentionJSON, 0).Err()
		if err != nil {
			log.Printf("Ошибка при сохранении данных в Redis: %v", err)
		}

		return &pb.InspectionDetentionResponse{Items: inspectionDetention}, nil
	} else if err != nil {
		return nil, err
	}

	// Данные найдены в кэше, десериализуем их
	var inspectionDetention []*pb.InspectionDetention
	err = json.Unmarshal([]byte(val), &inspectionDetention)
	if err != nil {
		log.Printf("Ошибка при десериализации данных из Redis: %v", err)
		return nil, err
	}

	// Возвращаем данные из кэша
	return &pb.InspectionDetentionResponse{Items: inspectionDetention}, nil
}

func (s *server) GetInspectionResults(ctx context.Context, _ *pb.Empty) (*pb.InspectionResultsResponse, error) {
	// Проверяем, есть ли данные в кэше Redis
	val, err := s.redis.Get(ctx, "inspectionResults").Result()
	if err == redis.Nil {
		// Данные не найдены в кэше, запрашиваем из базы данных
		query := `
				SELECT * FROM (
							SELECT '0' 'Code' ,'-- All --' 'Name'
							UNION ALL
							SELECT '1' 'Code' ,'with deficiency' 'Name'
							UNION ALL
							SELECT '2' 'Code' ,'without deficiency' 'Name'
							UNION ALL
							SELECT '3' 'Code' ,'detained' 'Name') X
		`
		rows, err := s.db.Query(query)
		if err != nil {
			return nil, err
		}
		defer rows.Close()

		var inspectionResults []*pb.InspectionResults
		for rows.Next() {
			var p pb.InspectionResults
			if err := rows.Scan(&p.Code, &p.Name); err != nil {
				return nil, err
			}
			inspectionResults = append(inspectionResults, &p)
		}

		if err := rows.Err(); err != nil {
			return nil, err
		}

		// Сериализуем данные в JSON перед сохранением в Redis
		inspectionResultJSON, err := json.Marshal(inspectionResults)
		if err != nil {
			log.Printf("Ошибка при сериализации данных: %v", err)
			return nil, err
		}

		err = s.redis.Set(ctx, "inspectionResults", inspectionResultJSON, 0).Err()
		if err != nil {
			log.Printf("Ошибка при сохранении данных в Redis: %v", err)
		}

		return &pb.InspectionResultsResponse{Items: inspectionResults}, nil
	} else if err != nil {
		return nil, err
	}

	// Данные найдены в кэше, десериализуем их
	var inspectionResults []*pb.InspectionResults
	err = json.Unmarshal([]byte(val), &inspectionResults)
	if err != nil {
		log.Printf("Ошибка при десериализации данных из Redis: %v", err)
		return nil, err
	}

	// Возвращаем данные из кэша
	return &pb.InspectionResultsResponse{Items: inspectionResults}, nil
}

func (s *server) GetMMSIToFlags(ctx context.Context, _ *pb.Empty) (*pb.MMSIToFlagsResponse, error) {
	// Проверяем, есть ли данные в кэше Redis
	val, err := s.redis.Get(ctx, "MMSIToFlags").Result()
	if err == redis.Nil {
		// Данные не найдены в кэше, запрашиваем из базы данных
		query := `
            SELECT  
                [t2].[Code],
                [t1].[MID]
            FROM [dbo].[MMSIToFlag] [t1] 
                INNER JOIN [dbo].[Countries] [t2] ON [t1].[FlagCode] = [t2].[ID]
        `
		rows, err := s.db.Query(query)
		if err != nil {
			return nil, err
		}
		defer rows.Close()

		var MMSIToFlags []*pb.MMSIToFlags
		for rows.Next() {
			var p pb.MMSIToFlags
			if err := rows.Scan(&p.FlagCode, &p.MID); err != nil {
				return nil, err
			}
			MMSIToFlags = append(MMSIToFlags, &p)
		}

		if err := rows.Err(); err != nil {
			return nil, err
		}

		// Сериализуем данные в JSON перед сохранением в Redis
		MMSIToFlagsJSON, err := json.Marshal(MMSIToFlags)
		if err != nil {
			log.Printf("Ошибка при сериализации данных: %v", err)
			return nil, err
		}

		err = s.redis.Set(ctx, "MMSIToFlags", MMSIToFlagsJSON, 0).Err()
		if err != nil {
			log.Printf("Ошибка при сохранении данных в Redis: %v", err)
		}

		return &pb.MMSIToFlagsResponse{Items: MMSIToFlags}, nil
	} else if err != nil {
		return nil, err
	}

	// Данные найдены в кэше, десериализуем их
	var MMSIToFlags []*pb.MMSIToFlags
	err = json.Unmarshal([]byte(val), &MMSIToFlags)
	if err != nil {
		log.Printf("Ошибка при десериализации данных из Redis: %v", err)
		return nil, err
	}

	// Возвращаем данные из кэша
	return &pb.MMSIToFlagsResponse{Items: MMSIToFlags}, nil
}

func (s *server) GetCallSignToFlags(ctx context.Context, _ *pb.Empty) (*pb.CallSignToFlagsResponse, error) {
	// Проверяем, есть ли данные в кэше Redis
	val, err := s.redis.Get(ctx, "CallSignToFlags").Result()
	if err == redis.Nil {
		// Данные не найдены в кэше, запрашиваем из базы данных
		query := `
            SELECT  
				[t2].[Code],
				[CallSignSeries],
				[LowerLimit],
				[UpperLimit]
  			FROM [dbo].[CallSignToFlag] [t1] 
				INNER JOIN [dbo].[Countries] [t2] ON [t1].[FlagCode] = [t2].[ID]
        `
		rows, err := s.db.Query(query)
		if err != nil {
			return nil, err
		}
		defer rows.Close()

		var CallSignToFlags []*pb.CallSignToFlags
		for rows.Next() {
			var p pb.CallSignToFlags
			if err := rows.Scan(&p.FlagCode, &p.CallSignSeries, &p.LowerLimit, &p.UpperLimit); err != nil {
				return nil, err
			}
			CallSignToFlags = append(CallSignToFlags, &p)
		}

		if err := rows.Err(); err != nil {
			return nil, err
		}

		// Сериализуем данные в JSON перед сохранением в Redis
		CallSignToFlagsJSON, err := json.Marshal(CallSignToFlags)
		if err != nil {
			log.Printf("Ошибка при сериализации данных: %v", err)
			return nil, err
		}

		err = s.redis.Set(ctx, "CallSignToFlags", CallSignToFlagsJSON, 0).Err()
		if err != nil {
			log.Printf("Ошибка при сохранении данных в Redis: %v", err)
		}

		return &pb.CallSignToFlagsResponse{Items: CallSignToFlags}, nil
	} else if err != nil {
		return nil, err
	}

	// Данные найдены в кэше, десериализуем их
	var CallSignToFlags []*pb.CallSignToFlags
	err = json.Unmarshal([]byte(val), &CallSignToFlags)
	if err != nil {
		log.Printf("Ошибка при десериализации данных из Redis: %v", err)
		return nil, err
	}

	// Возвращаем данные из кэша
	return &pb.CallSignToFlagsResponse{Items: CallSignToFlags}, nil
}

func (s *server) GetAuthorities(ctx context.Context, AuthUserName *pb.GetAuthority) (*pb.AuthoritiesListResponse, error) {
	// Проверяем, есть ли данные в кэше Redis
	val, err := s.redis.Get(ctx, "authorities").Result()
	if err == redis.Nil {
		// Данные не найдены в кэше, запрашиваем из базы данных
		query := `
			SELECT 
				[t1].[ID],
				[t1].[Code],
				[t1].[Name],
				[t3].[Code],
				CASE [t4].[Inherit] WHEN 1 THEN 1 ELSE 0 END,
      		FROM [dbo].[Countries] [t1]
			INNER JOIN [dbo].[CountriesMOUs] 		[t2] ON [t1].[ID] = [t2].[Country]
			INNER JOIN [dbo].[MOUs] 				[t3] ON [t2].[MOU] = [t3].[ID]
			INNER JOIN [dbo].[AccessToAuthorities] 	[t4] ON [t4].[Login] = @Login 
																AND [t1].[ID] = [t4].[Authority]
			LEFT JOIN  [dbo].[DistrictAccess] 		[t5] ON [t5].[Flag] = t1.[ID]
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
		err = s.redis.Set(ctx, "authorities", authoritiesJSON, 10*time.Minute).Err()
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
	val, err := s.redis.Get(ctx, "AuthoritiesAll").Result()
	if err == redis.Nil {
		// Данные не найдены в кэше, запрашиваем из базы данных
		query := `
            SELECT 
				[t1].[ID],
				[t1].[Code],
				[t1].[Name],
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

		err = s.redis.Set(ctx, "AuthoritiesAll", AuthoritiesAllJSON, 0).Err()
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
	val, err := s.redis.Get(ctx, "inspectors").Result()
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
		err = s.redis.Set(ctx, "inspectors", inspectorsJSON, 10*time.Minute).Err()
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
	val, err := s.redis.Get(ctx, "districts").Result()
	if err != nil {
		// Данные не найдены в кэше, запрашиваем из базы данных
		query := `
			SELECT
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

		err = s.redis.Set(ctx, "districts", districtsJSON, 0).Err()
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

func (s *server) GetPortsForUser(ctx context.Context, _ *pb.Empty) (*pb.PortsForUserResponse, error) {
	// Попробуем получить данные из Redis
	val, err := s.redis.Get(ctx, "PortsForUser").Result()
	if err != nil {
		// Данные не найдены в кэше, запрашиваем из базы данных
		query := `
			SELECT 
				t1.[ID],
				t1.[Code],
				t1.[Name],
				t3.[Code],
				t4.[Code],
				t5.[District],
				CASE t1.[Active] WHEN 1 THEN 'yes' ELSE 'no' END
			FROM [dbo].[Ports] [t1]
				INNER JOIN [dbo].[PortsMOUs] [t2] ON [t1].[ID] = [t2].[Port]
				INNER JOIN [dbo].[MOUs] [t3] ON [t2].[MOU] = [t3].[ID]
				INNER JOIN [dbo].[Countries] [t4] ON [t1].[Country] = [t4].[ID]
				LEFT  JOIN [dbo].[DistrictsPorts] [t5] ON [t1].[ID] = [t5].[Port]
		`
		rows, err := s.db.Query(query)
		if err != nil {
			return nil, err
		}
		defer rows.Close()

		var PortsForUser []*pb.PortsForUser
		for rows.Next() {
			var f pb.PortsForUser
			var district sql.NullString
			if err := rows.Scan(&f.ID, &f.Code, &f.Name, &f.MOU, &f.Country, &district, &f.Active); err != nil {
				return nil, err
			}

			if district.Valid {
				f.District = district.String
			} else {
				f.District = ""
			}

			PortsForUser = append(PortsForUser, &f)
		}

		if err := rows.Err(); err != nil {
			return nil, err
		}

		// Сериализуем данные в JSON перед сохранением в Redis
		PortsForUserJSON, err := json.Marshal(PortsForUser)
		if err != nil {
			log.Printf("Ошибка при сериализации данных: %v", err)
			return nil, err
		}

		err = s.redis.Set(ctx, "PortsForUser", PortsForUserJSON, 0).Err()
		if err != nil {
			log.Printf("Ошибка при сохранении данных в Redis: %v", err)
		}

		return &pb.PortsForUserResponse{Items: PortsForUser}, nil
	} else if err != nil {
		return nil, err
	}

	// Данные найдены в кэше, десериализуем их
	var PortsForUser []*pb.PortsForUser
	err = json.Unmarshal([]byte(val), &PortsForUser)
	if err != nil {
		log.Printf("Ошибка при десериализации данных из Redis: %v", err)
		return nil, err
	}

	// Возвращаем данные из кэша
	return &pb.PortsForUserResponse{Items: PortsForUser}, nil
}

func (s *server) GetPorts(ctx context.Context, AuthUserName *pb.GetPort) (*pb.PortsResponse, error) {
	// Проверяем, есть ли данные в кэше Redis
	val, err := s.redis.Get(ctx, "ports").Result()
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
		err = s.redis.Set(ctx, "ports", portsJSON, 10*time.Minute).Err()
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
	val, err := s.redis.Get(ctx, "flags").Result()
	if err != nil {
		// Данные не найдены в кэше, запрашиваем из базы данных
		query := `
			SELECT
				[ID],
				[Code],
				[Name],
				[Active]
			FROM [Countries]
			WHERE [Active] = 1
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

		err = s.redis.Set(ctx, "flags", flagsJSON, 0).Err()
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
	val, err := s.redis.Get(ctx, "Type").Result()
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

		err = s.redis.Set(ctx, "Type", TypeJSON, 0).Err()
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

func (s *server) GetClasses(ctx context.Context, _ *pb.Empty) (*pb.ClassesResponse, error) {
	// Попробуем получить данные из Redis
	val, err := s.redis.Get(ctx, "Classes").Result()
	if err != nil {
		// Данные не найдены в кэше, запрашиваем из базы данных
		query := `
			SELECT 
				[Code],
        		[Name],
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
			if err := rows.Scan(&f.Code, &f.Name, &f.Active); err != nil {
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
	val, err := s.redis.Get(ctx, "CertificateCode").Result()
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

		err = s.redis.Set(ctx, "CertificateCode", CertificateCodeJSON, 0).Err()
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
	val, err := s.redis.Get(ctx, "conventions").Result()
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

		err = s.redis.Set(ctx, "conventions", conventionsJSON, 0).Err()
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

func (s *server) GetDeficiencyGroups(ctx context.Context, AuthUserName *pb.GetDeficiencyGroup) (*pb.DeficiencyGroupsResponse, error) {
	// Попробуем получить данные из Redis
	val, err := s.redis.Get(ctx, "DeficiencyGroup").Result()
	if err != nil {
		// Данные не найдены в кэше, запрашиваем из базы данных
		query := `
			DECLARE @ILO BIT = (SELECT TOP(1)
									ISNULL(ILO,0)
								FROM [dbo].[AccessToAuthorities] [t1] 
                                    INNER JOIN [dbo].[Countries] [t2] ON [t1].[Authority] = [t2].[ID]  
                         WHERE [Login] = @AuthUserName 
						 	AND [ILO] = 1)

 			DECLARE @BallastWater BIT = (SELECT TOP(1)
											ISNULL(BallastWater,0)
										FROM [dbo].[AccessToAuthorities] [t1] 
                                            INNER JOIN [dbo].[Countries] [t2] ON [t1].[Authority] = [t2].[ID]  
                        				WHERE [Login] = @AuthUserName 
											AND [BallastWater] = 1)
			SELECT 
				[Code],
        		[Name],
        		CASE 
					WHEN [Active]=1 AND (LEFT(Code,2)!='18' AND Code!=148 )THEN 'yes' 
                	WHEN [Active]=1 AND LEFT(Code,2)='18' AND @ILO=1 THEN 'yes' 
					WHEN [Active]=1 AND Code=148 AND @BallastWater=1 THEN 'yes' ELSE 'no' END '@Active'
      		FROM [dbo].[DeficiencyGroups]
		`
		rows, err := s.db.QueryContext(ctx, query,
			sql.Named("AuthUserName", AuthUserName.Login),
		)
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

		err = s.redis.Set(ctx, "DeficiencyGroup", DeficiencyGroupJSON, 0).Err()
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

func (s *server) GetDeficiencyCodes(ctx context.Context, AuthUserName *pb.GetDeficiencyCode) (*pb.DeficiencyCodesResponse, error) {
	// Попробуем получить данные из Redis
	val, err := s.redis.Get(ctx, "DeficiencyCode").Result()
	if err != nil {
		// Данные не найдены в кэше, запрашиваем из базы данных
		query := `
			DECLARE @ILO BIT = (SELECT TOP(1)
									ISNULL(ILO,0)
								FROM [dbo].[AccessToAuthorities] [t1] 
                                    INNER JOIN [dbo].[Countries] [t2] ON [t1].[Authority] = [t2].[ID]  
                         WHERE [Login] = @AuthUserName 
						 	AND [ILO] = 1)

 			DECLARE @BallastWater BIT = (SELECT TOP(1)
											ISNULL(BallastWater,0)
										FROM [dbo].[AccessToAuthorities] [t1] 
                                            INNER JOIN [dbo].[Countries] [t2] ON [t1].[Authority] = [t2].[ID]  
                        				WHERE [Login] = @AuthUserName 
											AND [BallastWater] = 1)
			SELECT 
				[Code],
        		[Name],
        		[DefaultConvention],
        		[Convention1],
        		[Convention2],
        		[Convention3],
          		CASE 
					WHEN [Active]=1 AND ((Code NOT IN (01139,01140,01218,01219,01220,01221,01329,01330,01331,01336,01337,/*Балласт*/01136/*Балласт*/)) AND (LEFT(Code,2)!='18') AND (LEFT(Code,3)!='148')) THEN 'yes' 
                	WHEN [Active]=1 AND ((Code IN (01139,01140,01218,01219,01220,01221,01329,01330,01331,01336,01337)) OR (LEFT(Code,2)='18')) AND @ILO=1 THEN 'yes' 
					WHEN [Active]=1 AND ((Code IN (01136)) OR (LEFT(Code,3)='148')) AND @BallastWater=1 THEN 'yes' 
           		ELSE 'no' END
      		FROM [dbo].[DeficiencyCodes]
		`
		rows, err := s.db.QueryContext(ctx, query,
			sql.Named("AuthUserName", AuthUserName.Login),
		)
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

		err = s.redis.Set(ctx, "DeficiencyCode", DeficiencyCodeJSON, 0).Err()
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

func (s *server) GetDeficiencyActions(ctx context.Context, AuthUserName *pb.GetDeficiencyAction) (*pb.DeficiencyActionsResponse, error) {
	// Попробуем получить данные из Redis
	val, err := s.redis.Get(ctx, "DeficiencyAction").Result()
	if err != nil {
		// Данные не найдены в кэше, запрашиваем из базы данных
		query := `
			DECLARE @ILO BIT = (SELECT TOP(1)
									ISNULL(ILO,0)
								FROM [dbo].[AccessToAuthorities] [t1] 
                                    INNER JOIN [dbo].[Countries] [t2] ON [t1].[Authority] = [t2].[ID]  
                         WHERE [Login] = @AuthUserName 
						 	AND [ILO] = 1)

 			SELECT
				[Code],
        		[Name],
        		CASE 
					WHEN [Active]=1 AND Code!=49 THEN 'yes'
                	WHEN [Active]=1 AND Code=49 AND @ILO=1 THEN 'yes' ELSE 'no' END
      		FROM [dbo].[DeficiencyActions]
		`
		rows, err := s.db.QueryContext(ctx, query,
			sql.Named("AuthUserName", AuthUserName.Login),
		)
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

		err = s.redis.Set(ctx, "DeficiencyAction", DeficiencyActionJSON, 0).Err()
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

func (s *server) GetDistrictsUser(ctx context.Context, AuthUserName *pb.GetDistrictUser) (*pb.DistrictsUserResponse, error) {
	// Попробуем получить данные из Redis
	val, err := s.redis.Get(ctx, "DistrictsUser").Result()
	if err != nil {
		// Данные не найдены в кэше, запрашиваем из базы данных
		query := `
			SELECT DISTINCT
				[t1].[ID],
				[t1].[Name],
				[t5].[Code],
				COALESCE([t2].[Office], '')
			FROM [Districts] [t1]
				LEFT JOIN [DistrictsOffices] 	[t2] ON [t2].[District] = [t1].[ID]
				INNER JOIN [DistrictsPorts] 	[t3] ON [t3].[District] = [t1].[ID]
				INNER JOIN [Ports] 				[t4] ON [t4].[ID] = [t3].[Port]
				INNER JOIN [Countries] 			[t5] ON [t5].[ID] = [t4].[Country]
				INNER JOIN [AccessToDistricts] 	[t6] ON [t6].[Login] = @AuthUserName 
															AND [t6].[District] = [t1].[ID]
		`
		rows, err := s.db.QueryContext(ctx, query,
			sql.Named("AuthUserName", AuthUserName.Login),
		)
		if err != nil {
			return nil, err
		}
		defer rows.Close()

		var DistrictsUser []*pb.DistrictsUser
		for rows.Next() {
			var f pb.DistrictsUser
			if err := rows.Scan(&f.ID, &f.Name, &f.Country, &f.Office); err != nil {
				return nil, err
			}
			DistrictsUser = append(DistrictsUser, &f)
		}

		if err := rows.Err(); err != nil {
			return nil, err
		}

		// Сериализуем данные в JSON перед сохранением в Redis
		DistrictsUserJSON, err := json.Marshal(DistrictsUser)
		if err != nil {
			log.Printf("Ошибка при сериализации данных: %v", err)
			return nil, err
		}

		err = s.redis.Set(ctx, "DistrictsUser", DistrictsUserJSON, 0).Err()
		if err != nil {
			log.Printf("Ошибка при сохранении данных в Redis: %v", err)
		}

		return &pb.DistrictsUserResponse{Items: DistrictsUser}, nil
	} else if err != nil {
		return nil, err
	}

	// Данные найдены в кэше, десериализуем их
	var DistrictsUser []*pb.DistrictsUser
	err = json.Unmarshal([]byte(val), &DistrictsUser)
	if err != nil {
		log.Printf("Ошибка при десериализации данных из Redis: %v", err)
		return nil, err
	}

	// Возвращаем данные из кэша
	return &pb.DistrictsUserResponse{Items: DistrictsUser}, nil
}

func (s *server) GetAnnex2Items(ctx context.Context, _ *pb.Empty) (*pb.Annex2ItemsResponse, error) {
	// Попробуем получить данные из Redis
	val, err := s.redis.Get(ctx, "Annex2Items").Result()
	if err != nil {
		// Данные не найдены в кэше, запрашиваем из базы данных
		query := `
			SELECT 
				[Group],
	  			[Item],
	  			[Name]
			FROM [dbo].[RI_Annex2_Items]
			WHERE [Actual] = 1
		`
		rows, err := s.db.Query(query)
		if err != nil {
			return nil, err
		}
		defer rows.Close()

		var Annex2Items []*pb.Annex2Items
		for rows.Next() {
			var f pb.Annex2Items
			if err := rows.Scan(&f.Group, &f.Item, &f.Name); err != nil {
				return nil, err
			}
			Annex2Items = append(Annex2Items, &f)
		}

		if err := rows.Err(); err != nil {
			return nil, err
		}

		// Сериализуем данные в JSON перед сохранением в Redis
		Annex2ItemsJSON, err := json.Marshal(Annex2Items)
		if err != nil {
			log.Printf("Ошибка при сериализации данных: %v", err)
			return nil, err
		}

		err = s.redis.Set(ctx, "Annex2Items", Annex2ItemsJSON, 0).Err()
		if err != nil {
			log.Printf("Ошибка при сохранении данных в Redis: %v", err)
		}

		return &pb.Annex2ItemsResponse{Items: Annex2Items}, nil
	} else if err != nil {
		return nil, err
	}

	// Данные найдены в кэше, десериализуем их
	var Annex2Items []*pb.Annex2Items
	err = json.Unmarshal([]byte(val), &Annex2Items)
	if err != nil {
		log.Printf("Ошибка при десериализации данных из Redis: %v", err)
		return nil, err
	}

	// Возвращаем данные из кэша
	return &pb.Annex2ItemsResponse{Items: Annex2Items}, nil
}

func (s *server) GetCic(ctx context.Context, _ *pb.Empty) (*pb.CicResponse, error) {
	// Попробуем получить данные из Redis
	val, err := s.redis.Get(ctx, "Cic").Result()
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

		err = s.redis.Set(ctx, "Cic", CicJSON, 0).Err()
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

func (s *server) GetFic(ctx context.Context, _ *pb.Empty) (*pb.FicResponse, error) {
	// Попробуем получить данные из Redis
	val, err := s.redis.Get(ctx, "Fic").Result()
	if err != nil {
		// Данные не найдены в кэше, запрашиваем из базы данных
		query := `
			SELECT 
				[ID],
				[Name],
				[From],
				[To]
  			FROM [cic].[FICTitle]
		`
		rows, err := s.db.Query(query)
		if err != nil {
			return nil, err
		}
		defer rows.Close()

		var Fic []*pb.Fic
		for rows.Next() {
			var f pb.Fic
			if err := rows.Scan(&f.ID, &f.Name, &f.From, &f.To); err != nil {
				return nil, err
			}
			Fic = append(Fic, &f)
		}

		if err := rows.Err(); err != nil {
			return nil, err
		}

		// Сериализуем данные в JSON перед сохранением в Redis
		FicJSON, err := json.Marshal(Fic)
		if err != nil {
			log.Printf("Ошибка при сериализации данных: %v", err)
			return nil, err
		}

		err = s.redis.Set(ctx, "Fic", FicJSON, 0).Err()
		if err != nil {
			log.Printf("Ошибка при сохранении данных в Redis: %v", err)
		}

		return &pb.FicResponse{Items: Fic}, nil
	} else if err != nil {
		return nil, err
	}

	// Данные найдены в кэше, десериализуем их
	var Fic []*pb.Fic
	err = json.Unmarshal([]byte(val), &Fic)
	if err != nil {
		log.Printf("Ошибка при десериализации данных из Redis: %v", err)
		return nil, err
	}

	// Возвращаем данные из кэша
	return &pb.FicResponse{Items: Fic}, nil
}

func (s *server) GetECertificateStatuses(ctx context.Context, _ *pb.Empty) (*pb.ECertificateStatusesResponse, error) {
	// Попробуем получить данные из Redis
	val, err := s.redis.Get(ctx, "ECertificateStatus").Result()
	if err != nil {
		// Данные не найдены в кэше, запрашиваем из базы данных
		query := `
			SELECT 
				[Code],
				[Name]
		  FROM [dbo].[ECertificatesStatusCode]
		`
		rows, err := s.db.Query(query)
		if err != nil {
			return nil, err
		}
		defer rows.Close()

		var ECertificateStatus []*pb.ECertificateStatus
		for rows.Next() {
			var f pb.ECertificateStatus
			if err := rows.Scan(&f.Code, &f.Name); err != nil {
				return nil, err
			}
			ECertificateStatus = append(ECertificateStatus, &f)
		}

		if err := rows.Err(); err != nil {
			return nil, err
		}

		// Сериализуем данные в JSON перед сохранением в Redis
		ECertificateStatusJSON, err := json.Marshal(ECertificateStatus)
		if err != nil {
			log.Printf("Ошибка при сериализации данных: %v", err)
			return nil, err
		}

		err = s.redis.Set(ctx, "ECertificateStatus", ECertificateStatusJSON, 0).Err()
		if err != nil {
			log.Printf("Ошибка при сохранении данных в Redis: %v", err)
		}

		return &pb.ECertificateStatusesResponse{Items: ECertificateStatus}, nil
	} else if err != nil {
		return nil, err
	}

	// Данные найдены в кэше, десериализуем их
	var ECertificateStatus []*pb.ECertificateStatus
	err = json.Unmarshal([]byte(val), &ECertificateStatus)
	if err != nil {
		log.Printf("Ошибка при десериализации данных из Redis: %v", err)
		return nil, err
	}

	// Возвращаем данные из кэша
	return &pb.ECertificateStatusesResponse{Items: ECertificateStatus}, nil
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

	// Запуск HTTP сервера для gRPC Gateway (порт 8080)
	httpServer := &http.Server{
		Addr:    httpPort,
		Handler: mux,
	}

	fmt.Println("HTTP сервер (gRPC Gateway) запущен на порту", httpPort)
	if err := httpServer.ListenAndServe(); err != nil {
		log.Fatalf("Ошибка запуска HTTP сервера: %v", err)
	}
}
