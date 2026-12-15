import { useInfiniteQuery } from "@tanstack/react-query";
import { Avatar } from "./GalleryMedia";
import { PageActions } from "./PageActions";
import { listAuthors } from "./api";

export function AuthorList() {
  const query = useInfiniteQuery({
    queryKey: ["authors"],
    initialPageParam: undefined as string | undefined,
    queryFn: ({ pageParam, signal }) => listAuthors(pageParam, signal),
    getNextPageParam: last => last.data.nextMarker,
  });
  const authors = query.data?.pages.flatMap(page => page.data.items);
  return <section className="author-directory" aria-labelledby="authors-title">
    <h1 id="authors-title">作者</h1>
    {query.isPending && <p role="status">正在读取作者…</p>}
    {authors && (authors.length ? <ul>
      {authors.map(author => <li key={author.userId}>
        <a href={`/users/${author.userId}`}>
          <Avatar author={author.username} path={author.avatarPath} />
          <span><strong>@{author.username}</strong><small>已收录作品 {author.projectCount}</small></span>
        </a>
      </li>)}
    </ul> : !query.error && <p>暂未收录作者</p>)}
    <PageActions query={query} more="加载更多作者" />
  </section>;
}
