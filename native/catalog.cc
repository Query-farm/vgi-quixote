#include "vgi.h"

#ifdef VGI_UPSTREAM
namespace vq {
void Catalog::Register(quixote::Session& session) const {
  // The session owns the resolver. Keep the attachment, never the session, alive.
  session.RegisterCatalog(name_,
                          [catalog = *this, &session](std::string_view schema, std::string_view table) {
                            return catalog.Lookup(session, std::string(schema), std::string(table));
                          });
}
}  // namespace vq
#else
#include <quixote/provider_sql.h>

#include <algorithm>

namespace vq {
quixote::Query Catalog::Sql(const quixote::Session& session, std::string_view sql) const {
  quixote::providers::Catalog resolver;
  resolver.resolve = [&](const std::string& cat, const std::string& schema,
                         const std::string& name) -> std::optional<quixote::Query> {
    if (!std::ranges::equal(cat, name_, [](unsigned char a, unsigned char b) {
          return std::tolower(a) == std::tolower(b);
        }))
      return {};
    return Lookup(session, schema, name);
  };
  using Arg = quixote::providers::Argument;
  for (std::string kind : {"vgi_table", "vgi_scalar", "vgi_in_out", "vgi_aggregate"}) {
    resolver.functions[kind] = [&, kind](const std::vector<Arg>& params) {
      if (params.size() < 2 || !std::holds_alternative<std::string>(params[0]) ||
          !std::holds_alternative<std::string>(params[1]))
        throw std::invalid_argument("Expected schema and function name as strings");
      auto schema = std::get<std::string>(params[0]), name = std::get<std::string>(params[1]);
      if (kind == "vgi_table") {
        Args args;
        for (size_t i = 2; i < params.size(); ++i)
          std::visit(
              [&](const auto& value) {
                if constexpr (std::is_same_v<std::decay_t<decltype(value)>, quixote::Query>)
                  throw std::invalid_argument("Expected a literal producer argument");
                else
                  args.push_back(arrow::MakeScalar(value));
              },
              params[i]);
        return Function(session, schema, name, args);
      }
      if (params.size() != 3 || !std::holds_alternative<quixote::Query>(params[2]))
        throw std::invalid_argument("Expected a parenthesized SELECT");
      return Exchange(session, kind.substr(4), schema, name, std::get<quixote::Query>(params[2]));
    };
  }
  return quixote::providers::Sql(session, sql, resolver);
}
}  // namespace vq
#endif
