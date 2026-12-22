// Arrow request layouts from vgi-c 69ba438, include/vgi/generated/protocol.h.
#pragma once
#include <arrow/api.h>
namespace vq::wire {
inline constexpr char kProtocolVersion[] = "3.4.0";
using namespace arrow;
inline std::shared_ptr<Schema> CatalogAttachRequest() {
  return schema({field("name", utf8(), false), field("options", binary(), true),
                 field("data_version_spec", utf8(), true), field("implementation_version", utf8(), true),
                 field("client_capabilities", binary(), true)});
}
inline std::shared_ptr<Schema> CatalogAttachParams() {
  return schema({field("request", binary(), false)});
}
inline std::shared_ptr<Schema> CatalogDetachParams() {
  return schema({field("attach_opaque_data", binary(), false)});
}
inline std::shared_ptr<Schema> CatalogSchemasParams() {
  return schema(
      {field("attach_opaque_data", binary(), false), field("transaction_opaque_data", binary(), true)});
}
inline std::shared_ptr<Schema> CatalogSchemaContentsFunctionsParams() {
  return schema({field("attach_opaque_data", binary(), false),
                 field("path", list(field("item", utf8(), true)), false),
                 field("type", dictionary(int16(), utf8()), false),
                 field("transaction_opaque_data", binary(), true)});
}
inline std::shared_ptr<Schema> CatalogSchemaContentsTablesParams() {
  return schema({field("attach_opaque_data", binary(), false),
                 field("path", list(field("item", utf8(), true)), false),
                 field("transaction_opaque_data", binary(), true)});
}
inline std::shared_ptr<Schema> CatalogTableScanBranchesGetParams() {
  return schema({field("attach_opaque_data", binary(), false),
                 field("schema_path", list(field("item", utf8(), true)), false),
                 field("name", utf8(), false), field("at_unit", utf8(), true),
                 field("at_value", utf8(), true), field("transaction_opaque_data", binary(), true),
                 field("pushdown_filters", binary(), true)});
}
inline std::shared_ptr<Schema> BindRequest() {
  return schema(
      {field("function_name", utf8(), false), field("arguments", binary(), true),
       field("function_type", dictionary(int16(), utf8()), false), field("input_schema", binary(), true),
       field("settings", binary(), true), field("secrets", binary(), true),
       field("attach_opaque_data", binary(), true), field("transaction_opaque_data", binary(), true),
       field("resolved_secrets_provided", boolean(), false), field("at_unit", utf8(), true),
       field("at_value", utf8(), true),
       field("copy_from",
             struct_({field("format", utf8(), false), field("file_path", utf8(), false),
                      field("expected_schema", binary(), false)}),
             true),
       field("copy_to", struct_({field("format", utf8(), false), field("file_path", utf8(), false)}),
             true),
       field("schema_path", list(field("item", utf8(), true)), true),
       field("argument_names", list(field("item", utf8(), true)), true),
       field("arguments_location",
             struct_({field("ref", binary(), false), field("size", int64(), false),
                      field("sha256", utf8(), false)}),
             true)});
}
inline std::shared_ptr<Schema> InitRequest() {
  return schema({field("bind_call", binary(), false), field("output_schema", binary(), false),
                 field("bind_opaque_data", binary(), true),
                 field("projection_ids", list(field("item", int64(), true)), true),
                 field("pushdown_filters", large_binary(), true),
                 field("join_keys", list(field("item", large_binary(), true)), true),
                 field("split_tokens", list(field("item", large_binary(), true)), true),
                 field("row_limit", int64(), true), field("phase", dictionary(int16(), utf8()), true),
                 field("finalize_state_id", binary(), true), field("execution_id", binary(), true),
                 field("init_opaque_data", binary(), true), field("substream_id", binary(), true),
                 field("order_by_column_name", utf8(), true),
                 field("order_by_direction", dictionary(int16(), utf8()), true),
                 field("order_by_null_order", dictionary(int16(), utf8()), true),
                 field("order_by_limit", int64(), true),
                 field("tablesample_percentage", float64(), true),
                 field("tablesample_seed", int64(), true)});
}
inline std::shared_ptr<Schema> TableFunctionPlanRequest() {
  return schema({field("bind_call", binary(), false),
                 field("bind_opaque_data", binary(), true),
                 field("projection_ids", list(field("item", int64(), true)), true),
                 field("pushdown_filters", large_binary(), true),
                 field("join_keys", list(field("item", large_binary(), true)), true),
                 field("row_limit", int64(), true),
                 field("target_split_bytes", int64(), true),
                 field("min_splits", int64(), true),
                 field("max_splits_per_response", int64(), true),
                 field("cursor", binary(), true),
                 field("refined_filters", large_binary(), true),
                 field("filters_complete", boolean(), false),
                 field("start_position", binary(), true),
                 field("end_position", binary(), true),
                 field("order_by_column_name", utf8(), true),
                 field("order_by_direction", dictionary(int16(), utf8()), true),
                 field("order_by_null_order", dictionary(int16(), utf8()), true),
                 field("order_by_limit", int64(), true),
                 field("tablesample_percentage", float64(), true),
                 field("tablesample_seed", int64(), true)});
}
inline std::shared_ptr<Schema> AggregateBindRequest() {
  return schema({field("function_name", utf8(), false), field("arguments", binary(), false),
                 field("input_schema", binary(), true), field("settings", binary(), true),
                 field("secrets", binary(), true), field("attach_opaque_data", binary(), true),
                 field("schema_path", list(field("item", utf8(), true)), true),
                 field("argument_names", list(field("item", utf8(), true)), true)});
}
inline std::shared_ptr<Schema> AggregateUpdateRequest() {
  return schema({field("function_name", utf8(), false), field("execution_id", binary(), false),
                 field("input_batch", binary(), false), field("attach_opaque_data", binary(), true),
                 field("schema_path", list(field("item", utf8(), true)), true)});
}
inline std::shared_ptr<Schema> AggregateFinalizeRequest() {
  return schema({field("function_name", utf8(), false), field("execution_id", binary(), false),
                 field("group_ids_batch", binary(), false), field("output_schema", binary(), false),
                 field("attach_opaque_data", binary(), true),
                 field("schema_path", list(field("item", utf8(), true)), true)});
}
inline std::shared_ptr<Schema> AggregateDestructorRequest() {
  return schema({field("function_name", utf8(), false), field("execution_id", binary(), false),
                 field("group_ids_batch", binary(), false), field("attach_opaque_data", binary(), true),
                 field("schema_path", list(field("item", utf8(), true)), true)});
}
}  // namespace vq::wire
