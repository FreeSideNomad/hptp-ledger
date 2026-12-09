import { join } from "node:path";
const dir = join(import.meta.dir, "fixtures");
export const fixtureText = (name: string): Promise<string> => Bun.file(join(dir, name)).text();
export const fixture = async <T = unknown>(name: string): Promise<T> => JSON.parse(await fixtureText(name)) as T;
