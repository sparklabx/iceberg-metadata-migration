package migrate

// Go port of catalog/glue_registrar.py register_or_update.

import (
	"context"
	"errors"
	"strconv"
	"strings"

	"encoding/json/v2"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/glue"
	"github.com/aws/aws-sdk-go-v2/service/glue/types"
)

var icebergTypeMap = map[string]string{
	"boolean": "boolean", "int": "int", "long": "bigint", "float": "float", "double": "double",
	"decimal": "decimal", "date": "date", "time": "string", "timestamp": "timestamp",
	"timestamptz": "timestamp", "string": "string", "uuid": "string", "fixed": "binary", "binary": "binary",
}

func glueColumns(m Metadata) []types.Column {
	var schemas []struct {
		ID     *int64 `json:"schema-id"`
		Fields []struct {
			ID       int64  `json:"id"`
			Name     string `json:"name"`
			Required bool   `json:"required"`
			Type     any    `json:"type"`
		} `json:"fields"`
	}
	if json.Unmarshal(m["schemas"], &schemas) != nil || len(schemas) == 0 {
		return nil
	}
	var cur int64
	_ = json.Unmarshal(m["current-schema-id"], &cur)
	s := &schemas[0]
	for i := range schemas {
		if schemas[i].ID != nil && *schemas[i].ID == cur {
			s = &schemas[i]
			break
		}
	}
	cols := make([]types.Column, 0, len(s.Fields))
	for _, f := range s.Fields {
		t, _ := f.Type.(string)
		if obj, ok := f.Type.(map[string]any); ok {
			t, _ = obj["type"].(string)
		}
		gt, ok := icebergTypeMap[t]
		if !ok {
			gt = "string"
		}
		cols = append(cols, types.Column{
			Name: aws.String(f.Name), Type: aws.String(gt),
			Parameters: map[string]string{
				"iceberg.field.id":       strconv.FormatInt(f.ID, 10),
				"iceberg.field.optional": strconv.FormatBool(!f.Required),
				"iceberg.field.current":  "true",
			},
		})
	}
	return cols
}

// RegisterOrUpdate creates the Glue table, or updates metadata_location when
// it already exists (optimistic lock on VersionId, SkipArchive). Returns
// "created" or "updated".
func RegisterOrUpdate(ctx context.Context, c *glue.Client, db, table, metadataURI string, m Metadata) (string, error) {
	loc := metadataURI
	if i := strings.LastIndex(loc, "/metadata/"); i >= 0 {
		loc = loc[:i]
	}
	loc = strings.ReplaceAll(loc, "/_migrated", "")
	_, err := c.CreateTable(ctx, &glue.CreateTableInput{
		DatabaseName: &db,
		TableInput: &types.TableInput{
			Name:       &table,
			TableType:  aws.String("EXTERNAL_TABLE"),
			Parameters: map[string]string{"table_type": "ICEBERG", "metadata_location": metadataURI},
			StorageDescriptor: &types.StorageDescriptor{
				Location:            &loc,
				AdditionalLocations: []string{loc + "/data"},
				Columns:             glueColumns(m),
				Compressed:          false,
				InputFormat:         aws.String("org.apache.hadoop.mapred.FileInputFormat"),
				OutputFormat:        aws.String("org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat"),
				SerdeInfo:           &types.SerDeInfo{SerializationLibrary: aws.String("org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe")},
			},
			PartitionKeys: []types.Column{},
		},
	})
	if err == nil {
		return "created", nil
	}
	var exists *types.AlreadyExistsException
	if !errors.As(err, &exists) {
		return "", err
	}
	got, err := c.GetTable(ctx, &glue.GetTableInput{DatabaseName: &db, Name: &table})
	if err != nil {
		return "", err
	}
	params := map[string]string{}
	for k, v := range got.Table.Parameters {
		params[k] = v
	}
	params["metadata_location"] = metadataURI
	params["table_type"] = "ICEBERG"
	version := aws.ToString(got.Table.VersionId)
	if version == "" {
		version = "0"
	}
	_, err = c.UpdateTable(ctx, &glue.UpdateTableInput{
		DatabaseName: &db,
		TableInput: &types.TableInput{
			Name: &table, StorageDescriptor: got.Table.StorageDescriptor,
			PartitionKeys: got.Table.PartitionKeys, TableType: aws.String("EXTERNAL_TABLE"),
			Parameters: params,
		},
		SkipArchive: aws.Bool(true),
		VersionId:   &version,
	})
	if err != nil {
		return "", err
	}
	return "updated", nil
}
