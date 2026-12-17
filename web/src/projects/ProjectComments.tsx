import { useInfiniteQuery } from "@tanstack/react-query";
import { AuthorIdentity } from "./GalleryMedia";
import { PageActions } from "./PageActions";
import { listComments, type RootComment } from "./api";

const dateTime = new Intl.DateTimeFormat("zh-CN", { dateStyle: "medium", timeStyle: "short" });

function CommentBody({ comment }: { comment: RootComment }) {
  return <>
    <div className="comment-byline">
      <AuthorIdentity {...comment.author} />
      {comment.isProjectAuthor && <span className="comment-author-tag">作者</span>}
      <time dateTime={comment.createdAt}>{dateTime.format(new Date(comment.createdAt))}</time>
    </div>
    <p className="discussion-text">{comment.content.trim()}</p>
  </>;
}

export function ProjectComments({ projectId }: { projectId: string }) {
  const query = useInfiniteQuery({
    queryKey: ["project-comments", projectId],
    initialPageParam: undefined as string | undefined,
    queryFn: ({ pageParam, signal }) => listComments(projectId, pageParam, signal),
    getNextPageParam: last => last.data.nextMarker,
  });
  const comments = query.data?.pages.flatMap(page => page.data.items);
  const count = query.data?.pages[0]?.data.collectedCommentCount;
  return <section className="project-comments" aria-labelledby="project-comments-title">
    <h2 id="project-comments-title">评论</h2>
    {query.isPending && <p role="status">正在读取评论…</p>}
    {comments && (comments.length ? <>
      {count !== undefined && <p>已收录 {count} 条一级评论</p>}
      <ul className="comment-list">
        {comments.map(comment => <li key={comment.commentId}><CommentBody comment={comment} /></li>)}
      </ul>
    </> : !query.error && <p>暂未收录评论</p>)}
    <PageActions query={query} more="加载更多评论" />
  </section>;
}
