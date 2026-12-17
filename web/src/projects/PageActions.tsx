import type { UseInfiniteQueryResult } from "@tanstack/react-query";
import { Button } from "../components/ui/button";
import { RequestFailure } from "./presentation";

type PageQuery = Pick<UseInfiniteQueryResult, "error" | "isFetchNextPageError" |
  "hasNextPage" | "isFetching" | "isFetchingNextPage" | "refetch" | "fetchNextPage">;

export function PageActions({ query, more }: { query: PageQuery; more: string }) {
  if (query.error) return <RequestFailure error={query.error}
    retry={() => void (query.isFetchNextPageError ? query.fetchNextPage() : query.refetch())} />;
  if (!query.hasNextPage) return null;
  return <Button type="button" variant="outline" size="sm" disabled={query.isFetching}
    onClick={() => void query.fetchNextPage()}>
    {query.isFetchingNextPage ? "正在加载…" : more}
  </Button>;
}
