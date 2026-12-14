import type { Metadata } from 'next';
import ScrabbleSolver from './components/ScrabbleSolver';

export const metadata: Metadata = {
  title: 'Scrabble Shakeup Solver',
  description: 'Upload a Scrabble Shakeup screenshot to find top-scoring plays.',
  robots: {
    index: false,
    follow: false,
  },
};

export default function CheatYourWayToTheTopPage() {
  return <ScrabbleSolver />;
}
