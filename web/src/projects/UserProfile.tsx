import { useInfiniteQuery, useQuery } from "@tanstack/react-query";
import { Avatar } from "./GalleryMedia";
import { PageActions } from "./PageActions";
import { WorkGrid } from "./ProjectResults";
import { getUser, listProjects } from "./api";
import { RequestFailure } from "./presentation";

export function UserProfile({ userId }: { userId: string }) {
  const profile = useQuery({
    queryKey: ["user", userId],
    queryFn: ({ signal }) => getUser(userId, signal),
  });
  const works = useInfiniteQuery({
    queryKey: ["user-projects", userId],
    initialPageParam: undefined as string | undefined,
    queryFn: ({ pageParam, signal }) => listProjects({ authorId: userId, status: "active", limit: 20, marker: pageParam }, signal),
    getNextPageParam: last => last.data.nextMarker,
  });
  if (profile.isPending) return <p role="status">正在读取用户资料…</p>;
  if (profile.isError) return <RequestFailure error={profile.error} retry={() => void profile.refetch()} />;

  const { username, avatarPath, bio, projectCount } = profile.data.data;
  const items = works.data?.pages.flatMap(page => page.data.items);
  return <article className="user-profile">
    <header>
      <div className="user-profile-heading"><Avatar author={username} path={avatarPath} /><h1>{username}</h1></div>
      {bio && <p className="discussion-text">{bio}</p>}
    </header>
    <section aria-labelledby="user-projects-title">
      <h2 id="user-projects-title">已收录作品 {projectCount}</h2>
      {works.isPending && <p role="status">正在读取作品…</p>}
      {items && (items.length ? <WorkGrid items={items} search="" /> :
        !works.error && <p>暂未收录该用户的公开作品</p>)}
      <PageActions query={works} more="加载更多作品" />
    </section>
  </article>;
}
