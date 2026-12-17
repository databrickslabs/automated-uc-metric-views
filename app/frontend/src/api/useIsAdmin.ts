import { useQuery } from "@tanstack/react-query";
import { fetchMe } from "./client";

/**
 * Admin controls are enabled only after /api/me confirms admin status. Until the answer arrives
 * (or when identity cannot be resolved) the UI fails closed. The server enforces every rule
 * regardless; this only keeps non-admins from clicking into a 403.
 */
export function useIsAdmin(): { isAdmin: boolean; userName: string; isLoading: boolean } {
  const { data, isLoading } = useQuery({
    queryKey: ["me"],
    queryFn: fetchMe,
    staleTime: 5 * 60 * 1000,
    retry: false,
  });
  return { isAdmin: data?.is_admin === true, userName: data?.user_name ?? "", isLoading };
}
