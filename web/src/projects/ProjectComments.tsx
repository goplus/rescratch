import { useInfiniteQuery } from "@tanstack/react-query";
import { useId, useState } from "react";
import { Button } from "../components/ui/button";
import { AuthorIdentity } from "./GalleryMedia";
import { PageActions } from "./PageActions";
import { listComments, listReplies, type Reply, type RootComment } from "./api";

const dateTime = new Intl.DateTimeFormat("zh-CN", { dateStyle: "medium", timeStyle: "short" });

function CommentBody({ comment }: { comment: RootComment | Reply }) {
  const replyTo = "replyTo" in comment ? comment.replyTo : undefined;
  return <>
    <div className="comment-byline">
      <AuthorIdentity {...comment.author} />
      {comment.isProjectAuthor && <span className="comment-author-tag">作者</span>}
      <time dateTime={comment.createdAt}>{dateTime.format(new Date(comment.createdAt))}</time>
    </div>
    {replyTo && <p className="comment-reply-target">回复 <a href={`/users/${replyTo.userId}`}>@{replyTo.username}</a></p>}
    <p className="discussion-text">{comment.content}</p>
  </>;
}

function Replies({ projectId, commentId }: { projectId: string; commentId: string }) {
  const query = useInfiniteQuery({
    queryKey: ["project-replies", projectId, commentId],
    initialPageParam: undefined as string | undefined,
    queryFn: ({ pageParam, signal }) => listReplies(projectId, commentId, pageParam, signal),
    getNextPageParam: last => last.data.nextMarker,
  });
  const replies = query.data?.pages.flatMap(page => page.data.items);
  return <>
    {query.isPending && <p role="status">正在读取回复…</p>}
    {replies && (replies.length ? <ul className="comment-list">
      {replies.map(reply => <li key={reply.commentId}><CommentBody comment={reply} /></li>)}
    </ul> : !query.error && <p>暂未收录回复</p>)}
    <PageActions query={query} more="加载更多回复" />
  </>;
}

function CommentThread({ projectId, comment }: { projectId: string; comment: RootComment }) {
  const [expanded, setExpanded] = useState(false);
  const repliesId = useId();
  return <li>
    <CommentBody comment={comment} />
    {comment.replyCount !== "0" && <>
      <Button type="button" variant="ghost" size="sm" aria-expanded={expanded} aria-controls={repliesId}
        onClick={() => setExpanded(!expanded)}>
        {expanded ? "收起回复" : `展开 ${comment.replyCount} 条回复`}
      </Button>
      <div id={repliesId} hidden={!expanded} className="comment-replies">
        {expanded && <Replies projectId={projectId} commentId={comment.commentId} />}
      </div>
    </>}
  </li>;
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
      {count !== undefined && <p>已收录 {count} 条评论（含回复）</p>}
      <ul className="comment-list">
        {comments.map(comment => <CommentThread key={comment.commentId} projectId={projectId} comment={comment} />)}
      </ul>
    </> : !query.error && <p>暂未收录评论</p>)}
    <PageActions query={query} more="加载更多评论" />
  </section>;
}
